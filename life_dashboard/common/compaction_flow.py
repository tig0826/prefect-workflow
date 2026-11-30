"""
Iceberg table compaction flow.

Runs daily to prevent small-file accumulation in incremental merge tables.

Targets are discovered mechanically from the dbt-managed lifeos schemas
(life_silver / life_gold) rather than a hardcoded list, so newly added dbt
models are picked up automatically. The raw ingestion layers (life / life_bronze)
are intentionally excluded: they hold non-Iceberg external tables that don't
support EXECUTE optimize.
"""
import logging
import time
from prefect import flow, task
from common.retry_policy import STORAGE_RETRY
from common.trino_api import TrinoAPI

log = logging.getLogger(__name__)

TRINO = TrinoAPI(host="trino.mynet", port=80, user="tig", catalog="iceberg")

# dbt writes managed Iceberg tables here (see dbt_lifeos/dbt_project.yml:
# silver -> life_silver, intermediate/gold -> life_gold).
TARGET_SCHEMAS = ["life_silver", "life_gold"]


@task(name="Discover Iceberg tables", **STORAGE_RETRY)
def discover_tables() -> list[tuple[str, str]]:
    """List base tables in the target schemas, skipping dbt transient temp tables.

    Views (dbt models materialized as view) are excluded via table_type: they
    don't support ALTER TABLE EXECUTE optimize.
    """
    schema_list = ", ".join(f"'{s}'" for s in TARGET_SCHEMAS)
    df = TRINO.execute_query(
        "SELECT table_schema, table_name "
        "FROM iceberg.information_schema.tables "
        f"WHERE table_schema IN ({schema_list}) "
        "AND table_type = 'BASE TABLE' "
        "AND table_name NOT LIKE '%__dbt_tmp' "
        "ORDER BY table_schema, table_name"
    )
    tables = [(row.table_schema, row.table_name) for row in df.itertuples()]
    log.info(f"Discovered {len(tables)} table(s) across {TARGET_SCHEMAS}")
    return tables


# Maintenance policy (shared vocabulary with dqx/iceberg_maintenance).
FILE_SIZE_THRESHOLD = "128MB"  # optimize rewrites only files smaller than this
RETENTION = "7d"               # snapshots / orphan files older than this are reclaimed

# Raised when a maintenance procedure is run against a non-Iceberg external
# table or a view. Those don't support it, so skip rather than fail the flow.
_SKIP_MARKERS = ("Not an Iceberg table", "is not supported for views")


def _execute(action: str, sql: str, schema: str, table: str) -> bool:
    """Run a maintenance DDL; skip relations that don't support it.

    Returns True if it ran, False if skipped. Real failures propagate (with the
    task's retries) so a genuine storage error still surfaces.
    """
    try:
        TRINO.execute_action(sql)
        log.info(f"{action}: {schema}.{table}")
        return True
    except Exception as e:
        if any(m in str(e) for m in _SKIP_MARKERS):
            log.warning(f"Skipped {action} (unsupported relation): {schema}.{table}")
            return False
        raise


@task(name="Maintain Iceberg table", **STORAGE_RETRY)
def maintain_table(schema: str, table: str, reclaim: bool = False):
    """optimize (always) -> expire_snapshots + remove_orphan_files (only if reclaim).

    optimize compacts small files into ~128MB ones and is cheap; it is the daily
    job that keeps the pipeline healthy.

    The reclaim ops are gated behind `reclaim` because BOTH are brutally slow on
    the single NFS/ZFS MinIO backend: expire_snapshots must delete the data files
    of every expiring snapshot (a huge one-time backlog since reclaim had never
    run), and remove_orphan_files recursively LISTs each table's whole object-store
    tree. Running them daily on all tables turned a ~10min job into a 12h+ run that
    hammered MinIO all day and starved the pipeline (2026-07-11). They run weekly.
    """
    rel = f'"{schema}"."{table}"'
    if not _execute(
        "Optimized",
        f"ALTER TABLE {rel} EXECUTE optimize(file_size_threshold => '{FILE_SIZE_THRESHOLD}')",
        schema, table,
    ):
        return  # non-Iceberg / view: reclaim ops won't apply either
    if reclaim:
        _execute(
            "Expired snapshots",
            f"ALTER TABLE {rel} EXECUTE expire_snapshots(retention_threshold => '{RETENTION}')",
            schema, table,
        )
        _execute(
            "Removed orphan files",
            f"ALTER TABLE {rel} EXECUTE remove_orphan_files(retention_threshold => '{RETENTION}')",
            schema, table,
        )


# Runaway guard: on 2026-07-11 the first run with reclaim enabled ran 12h+ and
# hammered MinIO all day. optimize-only should finish in ~10min; the weekly
# reclaim run is heavier but this caps it -- hitting it means something is wrong.
COMPACTION_TIMEOUT_SECONDS = 10800  # 3h

# ── 週次 reclaim を「続きから」回す（2026-10-28）──────────────────────────
# ★何が起きていたか★
# 週次の reclaim（expire_snapshots + remove_orphan_files）は 55 表を名前順に1つずつ回していたが、
# 9/5 以降 8 週連続で 3 時間の timeout に当たり、毎回 26 番目あたり（life_gold.mrt_ai_*）で打ち切られていた。
# 次の週もまた 1 番目からやり直すので、後半の約 30 表（life_silver 全部を含む）は一度も reclaim されず、
# life_silver.aw_window_events は 16,824 版（8/29 から全部）、fitbit_sleep_stages は 8,824 版が溜まっていた。
# 10 分ごとの dbt で 1 表あたり 1 日 150 版近く増える。MinIO の容量（3.6TiB）と、
# fitbit_sleep_stages の OPTIMIZER_TIMEOUT（metadata が重すぎて計画が立たない）の原因と考えられる。
#
# ★直し方★
#  1. 前回 reclaim できた日を Prefect Variable に残し、「長く reclaim されていない表 → 版の多い表」の順に回す
#  2. 予算（RECLAIM_BUDGET_SECONDS）を超えたら新しい表には手を付けずに終わる（timeout で殺されない）
#     → 次の週は残りから始まるので、全表に順番が回る
#  3. 版が溜まりすぎた表は、保持期間を段階的に縮めて消す（1回の expire で数千版を一度に消さない）
#  4. 溜まった分を一度に片付けるための手動 flow（iceberg_reclaim_catchup_flow）。夜間に長めの予算で回す
RECLAIM_STATE_VAR = "iceberg_reclaim_state"     # {"schema.table": "YYYY-MM-DD"}
RECLAIM_BUDGET_SECONDS = 9000                   # 2.5h。3h の timeout より前に自分で止まる
CATCHUP_TIMEOUT_SECONDS = 8 * 3600
# 段階的に縮める保持期間（日）。最後は RETENTION（7d）
STEP_RETENTION_DAYS = [60, 45, 30, 21, 14]
STEP_DAYS = 5                                   # 版の多い表は、一番古い版から5日ずつ消す
RETENTION_DAYS = 7                              # RETENTION と同じ日数
ORPHAN_RESERVE_SECONDS = 5400                   # 残り時間がこれ未満なら orphan 削除は次回に回す（数時間かかる表がある）
MANY_SNAPSHOTS = 1500                           # これを超える表は段階的に expire する


def _load_state() -> dict:
    from prefect.variables import Variable

    try:
        v = Variable.get(RECLAIM_STATE_VAR, default=None)
        return dict(v) if isinstance(v, dict) else {}
    except Exception as e:  # noqa: BLE001
        log.warning(f"reclaim state を読めない（全表を未実施として扱う）: {e}")
        return {}


def _save_state(state: dict) -> None:
    from prefect.variables import Variable

    try:
        Variable.set(RECLAIM_STATE_VAR, state, overwrite=True)
    except Exception as e:  # noqa: BLE001
        log.warning(f"reclaim state を保存できない: {e}")


def _snapshot_count(schema: str, table: str) -> int:
    try:
        df = TRINO.execute_query(f'SELECT count(*) AS n FROM "{schema}"."{table}$snapshots"')
        return int(df.iloc[0]["n"])
    except Exception:  # noqa: BLE001
        return 0


@task(name="Reclaim Iceberg table", **STORAGE_RETRY)
def reclaim_table(schema: str, table: str, snapshots: int) -> bool:
    """expire_snapshots（版が多ければ段階的に）→ remove_orphan_files。

    消えるのは RETENTION より古い「版」と、どの版からも参照されないファイルだけで、今のデータは変わらない。
    """
    return expire_table(schema, table, snapshots) == "done" and (remove_orphans(schema, table) or True)


def _oldest_snapshot_age_days(schema: str, table: str) -> int | None:
    try:
        df = TRINO.execute_query(
            f'SELECT date_diff(\'day\', min(committed_at), current_timestamp) AS d FROM "{schema}"."{table}$snapshots"'
        )
        return int(df.iloc[0]["d"])
    except Exception:  # noqa: BLE001
        return None


def expire_table(schema: str, table: str, snapshots: int, deadline: float | None = None) -> str:
    """古い版を消す。返り値: "done"（RETENTION まで消した）/ "partial"（時間切れで途中まで）/ "skipped"。

    ★2026-11-18: 段階を細かくした★ 以前は 60/45/30/21/14日の5段階で、2万版ある表は1段で数時間かかり、
    3時間の timeout の中で1表も終わらなかった（11/14: aw_window_events 21,952版で打ち切り、記録も残らず）。
    今は一番古い版から STEP_DAYS 日ずつ消し、段の合間に締め切り（deadline）を確かめて自分で止まる。
    消した分は段ごとに確定するので、途中で止まっても次回はその続きから軽くなる。
    """
    rel = f'"{schema}"."{table}"'
    if snapshots > MANY_SNAPSHOTS:
        oldest = _oldest_snapshot_age_days(schema, table)
        steps = (list(range(oldest - STEP_DAYS, RETENTION_DAYS, -STEP_DAYS))
                 if oldest and oldest > RETENTION_DAYS + STEP_DAYS else STEP_RETENTION_DAYS)
        for days in steps:
            if deadline is not None and time.monotonic() > deadline:
                print(f"⏸  {schema}.{table}: 時間切れで >{days}d から先は次回")
                return "partial"
            if not _execute(
                f"Expired snapshots (>{days}d)",
                f"ALTER TABLE {rel} EXECUTE expire_snapshots(retention_threshold => '{days}d')",
                schema, table,
            ):
                return "skipped"
    if deadline is not None and time.monotonic() > deadline:
        return "partial"
    return "done" if _execute(
        "Expired snapshots",
        f"ALTER TABLE {rel} EXECUTE expire_snapshots(retention_threshold => '{RETENTION}')",
        schema, table,
    ) else "skipped"


def remove_orphans(schema: str, table: str) -> bool:
    """どの版からも参照されないファイルを消す。ファイル数が多い表では数時間かかることがある。"""
    rel = f'"{schema}"."{table}"'
    return _execute(
        "Removed orphan files",
        f"ALTER TABLE {rel} EXECUTE remove_orphan_files(retention_threshold => '{RETENTION}')",
        schema, table,
    )


def _reclaim_in_budget(budget_seconds: int) -> dict:
    import datetime
    import time

    started = time.monotonic()
    state = _load_state()
    tables = discover_tables()
    plan = []
    for schema, table in tables:
        key = f"{schema}.{table}"
        plan.append((state.get(key, "0000-00-00"), -_snapshot_count(schema, table), schema, table))
    plan.sort()  # 長く reclaim されていない順、同じなら版の多い順
    print("reclaim の順番（先頭10件）: " + ", ".join(
        f"{s}.{t}({-n}版, 前回 {d if d != '0000-00-00' else 'なし'})" for d, n, s, t in plan[:10]))

    done, skipped_for_budget = [], []
    for last, neg_n, schema, table in plan:
        if time.monotonic() - started > budget_seconds:
            skipped_for_budget.append(f"{schema}.{table}")
            continue
        t0 = time.monotonic()
        try:
            ok = expire_table(schema, table, -neg_n, deadline=started + budget_seconds)
        except Exception as e:  # noqa: BLE001
            # 1表の失敗で全体を止めない。次の週にまた先頭の方に来る
            print(f"⚠️ reclaim 失敗: {schema}.{table}: {str(e)[:200]}")
            continue
        if ok == "partial":
            # 途中まででも記録して後ろに回す（同じ巨大な表が毎回先頭に来て、他の表が永久に待たされないように）
            state[f"{schema}.{table}"] = datetime.date.today().isoformat()
            _save_state(state)
            done.append(f"{schema}.{table}({-neg_n}版, 途中まで, {int(time.monotonic() - t0)}s)")
            continue
        if ok != "done":
            continue
        # 版を消し終えた時点で記録する。orphan 削除の途中で timeout に殺されても、
        # 同じ表をもう一度先頭からやり直さない（2026-11-07: aw_afk_events は
        # 19,967→2,131版まで減ったのに、orphan 削除中に殺されて記録が残らなかった）。
        state[f"{schema}.{table}"] = datetime.date.today().isoformat()
        _save_state(state)
        remaining = budget_seconds - (time.monotonic() - started)
        if remaining > ORPHAN_RESERVE_SECONDS:
            try:
                remove_orphans(schema, table)
                note = ""
            except Exception as e:  # noqa: BLE001
                note = ", orphan 失敗"
                print(f"⚠️ orphan 削除失敗: {schema}.{table}: {str(e)[:200]}")
        else:
            # 参照されないファイルが残るだけで害は無い。次にこの表の番が来たときに消える
            note = ", orphan は次回"
        done.append(f"{schema}.{table}({-neg_n}版, {int(time.monotonic() - t0)}s{note})")
    print(f"reclaim 完了 {len(done)} 表: {', '.join(done)}")
    if skipped_for_budget:
        print(f"⏭  時間切れで次回に回した {len(skipped_for_budget)} 表: {', '.join(skipped_for_budget)}")
    return {"done": len(done), "deferred": len(skipped_for_budget)}


# ★古い管理ファイル（metadata.json）を書き込みのたびに消す（2026-11-20）★
# Iceberg は書き込みのたびに、全部の版の一覧を書いた metadata.json を新しく作る。既定では古いものを消さないので、
# 10分ごとの書き込みで 1個10〜20MB の metadata.json が表ごとに2〜3万個たまり、iceberg バケットが 6.7TiB になった
# （データ本体は全表で約13GB）。Trino 480 から表の設定で「直近 N 個だけ残して古いものは消す」ができる。
# 11/20 に全表へ手で付けた。ここでは毎晩、付いていない表（dbt が新しく作った表など）に付け直す。
# 一覧から外れた古いもの（設定前に溜まった分）は自動では消えないので、remove_orphan_files で消す。
METADATA_PREVIOUS_VERSIONS = 10


def ensure_metadata_cleanup(tables: list[tuple[str, str]]) -> None:
    fixed = []
    for schema, table in tables:
        try:
            df = TRINO.execute_query(
                f'SELECT value FROM "{schema}"."{table}$properties" '
                "WHERE key = 'write.metadata.delete-after-commit.enabled'"
            )
            if len(df) and str(df.iloc[0]["value"]).lower() == "true":
                continue
            TRINO.execute_action(
                f'ALTER TABLE "{schema}"."{table}" SET PROPERTIES delete_after_commit_enabled = true, '
                f"max_previous_versions = {METADATA_PREVIOUS_VERSIONS}"
            )
            fixed.append(f"{schema}.{table}")
        except Exception as e:  # noqa: BLE001 - 1表の失敗で掃除全体を止めない
            log.warning(f"metadata cleanup の設定に失敗: {schema}.{table}: {str(e)[:160]}")
    if fixed:
        print(f"古い管理ファイルを消す設定を付けた: {', '.join(fixed)}")


@flow(name="Iceberg Compaction", log_prints=True, timeout_seconds=COMPACTION_TIMEOUT_SECONDS)
def iceberg_compaction_flow(reclaim: bool = False):
    """Compact + optionally reclaim all lifeos Iceberg tables.

    reclaim=False (daily): optimize only -- fast, no MinIO stress.
    reclaim=True  (weekly): optimize に加えて、予算内で reclaim を「続きから」回す（上の説明参照）。
    """
    mode = "optimize + reclaim（予算内・続きから）" if reclaim else "optimize only"
    print(f"=== Maintaining all lifeos Iceberg tables ({mode}) ===")
    tables = discover_tables()
    ensure_metadata_cleanup(tables)
    for schema, table in tables:
        maintain_table(schema, table, reclaim=False)
    print(f"Optimize complete ({len(tables)} tables).")
    if reclaim:
        return _reclaim_in_budget(RECLAIM_BUDGET_SECONDS - 1800)  # optimize の分（〜30分）を差し引く


@flow(name="Iceberg Reclaim Catch-up", log_prints=True, timeout_seconds=CATCHUP_TIMEOUT_SECONDS)
def iceberg_reclaim_catchup_flow(budget_hours: float = 7.0):
    """溜まった古い版を一度に片付けるための手動 flow（夜間に1回だけ回す想定）。

    週次と同じ順番・同じ記録を使うので、途中で止まっても続きは週次が引き継ぐ。
    """
    budget = int(min(budget_hours * 3600, CATCHUP_TIMEOUT_SECONDS - 1800))
    print(f"=== Reclaim catch-up (予算 {budget // 60} 分) ===")
    return _reclaim_in_budget(budget)


if __name__ == "__main__":
    iceberg_compaction_flow()
