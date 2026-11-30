import sys
import os
import time
from prefect import flow
from prefect_dbt import PrefectDbtRunner, PrefectDbtSettings
from dbt_common.events.base_types import EventLevel

sys.path.append(os.path.dirname(os.path.abspath(__file__)))
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common.trino_tasks import sync_table_partition

DBT_PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))

# A single dbt model erroring aborts the whole `build`, failing the flow and
# firing an alert. Most such errors are transient object-store blips: MinIO drives
# on the shared NFS/ZFS backend briefly go offline (30s drive health-check
# timeout) under IOPS pressure, so an Iceberg metadata/data read fails mid-build
# (ICEBERG_INVALID_METADATA / HIVE_FILESYSTEM_ERROR) even though the tables read
# fine seconds later. Retry the build after a short wait so these self-heal;
# genuine, persistent errors still surface once the attempts are exhausted.
# Root cause is infra (MinIO on a single NFS share) -- see the minio-on-nfs memo.
DBT_BUILD_ATTEMPTS = 3
DBT_RETRY_WAIT_SECONDS = 45


def _dbt_build_with_retry(select_args: list[str]) -> None:
    last_error: Exception | None = None
    for attempt in range(1, DBT_BUILD_ATTEMPTS + 1):
        try:
            PrefectDbtRunner(
                settings=PrefectDbtSettings(
                    project_dir=DBT_PROJECT_DIR,
                    profiles_dir=DBT_PROJECT_DIR,
                    log_level=EventLevel.INFO,
                )
            ).invoke(["build", *select_args])
            return
        except Exception as e:  # noqa: BLE001 - retry any build failure
            last_error = e
            if attempt < DBT_BUILD_ATTEMPTS:
                print(
                    f"dbt build {select_args} failed (attempt {attempt}/{DBT_BUILD_ATTEMPTS}): "
                    f"{e}. Likely a transient object-store blip (MinIO drive offline); "
                    f"retrying in {DBT_RETRY_WAIT_SECONDS}s."
                )
                time.sleep(DBT_RETRY_WAIT_SECONDS)
    assert last_error is not None
    raise last_error


# ★作り直す範囲（2026-11-19）★
# 10分ごとの run は silver・gold とも直近2日（今日・昨日・一昨日）だけ作り直す。
# 1日1回（JST 5時以降の最初の run）だけ、両方とも7日分を作り直して遅れて届いたデータを拾う
# （Google Health は5日前まで取り直す、AW の取りこぼし埋め、あすけんの後からの記録など）。
#
# なぜ減らしたか: 以前は10分ごとに silver 14日・gold 7日を書き直していた。Iceberg は書き込みのたびに
# 版（snapshot）と管理ファイルを残すので、MinIO の iceberg バケットが 6.6TiB（今のデータは0.4GB）まで膨らみ、
# 掃除（expire_snapshots）が追いつかなくなった。頻度はリアルタイム性のために10分のまま、範囲を絞る。
#
# 7日より前を直したいとき（スマホの同期が1週間以上止まった等）は reprocess_days を渡して手動で流す:
#   uv run prefect deployment run 'LifeOS Integrated Data Pipeline/life_data_pipeline' --param reprocess_days=30
#
# 以前は gold だけ7日・silver 14日で、後から直った silver が gold に伝わらない取り残しがあった
# （2026-11-08: スマホ解錠の日次マートで74日分が古いまま）。今は両方同じ範囲にそろえている。
DAYS_FAST = 2
DAYS_DAILY = 7
DAILY_HOUR_JST = 5  # この時刻以降の最初の run で1回
DAILY_VARIABLE = "dbt_gold_wide_last_date"  # 名前は互換のため据え置き（中身は「7日分を作り直した日」）


def _scheduled_reprocess_days() -> int:
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from prefect.variables import Variable

    now = datetime.now(ZoneInfo("Asia/Tokyo"))
    today = now.date().isoformat()
    try:
        last = Variable.get(DAILY_VARIABLE, default="")
        if now.hour >= DAILY_HOUR_JST and last != today:
            return DAYS_DAILY  # 済みの印は build が通ってから付ける（_mark_daily_done）
    except Exception as e:  # noqa: BLE001 - Variable が読めなくても通常の run は止めない
        print(f"{DAILY_VARIABLE} を読めなかった（今回は{DAYS_FAST}日分）: {e}")
    return DAYS_FAST


def _mark_daily_done() -> None:
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from prefect.variables import Variable

    try:
        Variable.set(DAILY_VARIABLE, datetime.now(ZoneInfo("Asia/Tokyo")).date().isoformat(), overwrite=True)
    except Exception as e:  # noqa: BLE001
        print(f"{DAILY_VARIABLE} を書けなかった（次の run でもう一度{DAYS_DAILY}日分を作る）: {e}")


@flow(name="LifeOS Integrated Data Pipeline")
def main_data_flow(reprocess_days: int | None = None):
    """
    reprocess_days overrides the incremental look-back for both layers; leave it unset
    on scheduled runs. Set it after an upstream outage longer than the default window:
    the silver models filter bronze on `dt >= current_date - reprocess_days`, so rows
    backfilled into bronze beyond that boundary are silently never picked up. A late
    2026-07/08 MinIO outage stranded three weeks of timeline data in bronze this way.
    """
    sync_table_partition(table_name="timeline_external")

    days = reprocess_days or _scheduled_reprocess_days()
    silver_vars = ["--vars", f"reprocess_days: {days}"]
    gold_vars = ["--vars", f"reprocess_days: {days}"]
    print(f"reprocess_days = {days}（silver・gold とも）")

    print("STEP 1: Building Silver & Intermediate layers...")
    _dbt_build_with_retry(["--select", "models/silver", "models/intermediate", *silver_vars])

    print("STEP 2: Building Gold layer...")
    _dbt_build_with_retry(["--select", "models/gold", *gold_vars])
    if not reprocess_days and days == DAYS_DAILY:
        _mark_daily_done()


if __name__ == "__main__":
    main_data_flow()
