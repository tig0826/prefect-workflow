"""古い Iceberg 管理ファイル（metadata.json）を、MinIO の一覧を使わずに少しずつ消す flow（2026-11-21 作り直し）。

★なぜ必要か★
Iceberg は書き込みのたびに「全部の版の一覧」を書いた metadata.json を新しく作り、既定では古いものを消さない。
10分ごとの書き込みで 1個10〜20MB の metadata.json が表ごとに2〜3万個たまり、iceberg バケットが 6.7TiB になった
（データ本体は全表で約13GB）。11/20 に全表へ `delete_after_commit_enabled = true, max_previous_versions = 10` を付けたので
これからは増えないが、それより前に「過去の管理ファイルの一覧（metadata-log）」から外れていたものは自動では消えない。

★MinIO の一覧を使わない理由★
MinIO（16ドライブが同じ NFS 上）の一覧は、絞り込みの広さではなくフォルダ全体の大きさで遅くなる。
  ・metadata/ を2桁で区切った一覧 → MinIO を数十分占領し、取り込みまで失敗（11/21）
  ・通し番号100個ぶんに絞った一覧でも、price_hourly では5分×2回でタイムアウト（11/21）
管理ファイルの metadata-log を過去へたどる方法も、11/20 以降の書き込みで途中が消えていて使えない表が多い。

★やり方★
  1. nas01 で MinIO のドライブ1本ぶんのフォルダを find する（ZFS を直接読むので速い。読むだけ）。
     MinIO はファイル1個を「ファイル名のフォルダ」として各ドライブに置いているので、フォルダ名 = S3 のキーになる。
     結果（キーと更新時刻）を gzip して MinIO の iceberg バケットの _maintenance/metadata_keys.tsv.gz に置く:
       cd /tank/k8s-home/pvc-b9dc1aed-f039-4481-8d5a-bebc39245dec/data/iceberg   # ドライブ1本（どれでもよい）
       sudo find warehouse -mindepth 4 -maxdepth 4 -path 'warehouse/*/*/metadata/*' -name '*.metadata.json' \\
         -printf '%p\\t%T@\\n' | gzip > ~/metadata_keys.tsv.gz
       mc cp ~/metadata_keys.tsv.gz <alias>/iceberg/_maintenance/metadata_keys.tsv.gz
     一覧は作った時点のもの。flow は通し番号の境目を Trino から取り直すので、多少古くても今使っている管理ファイルは消さない。
  2. この flow はそれを1回読み（一覧ではなく1ファイルの GET）、表ごとに「消してよいもの」を選んで、
     MinIO の S3 API で名前を指定して少しずつ消す。ディスク上のファイルは直接触らない。

★消すもの / 消さないもの★
  消す:   Trino に今ある表の metadata/ の「<通し番号>-<uuid>.metadata.json」のうち、
          通し番号が今の metadata-log の一番古い番号より小さく、更新から min_age_hours 以上たったもの
          （通し番号の境目は flow を流したときに Trino から取り直す）
  消さない: 今の表が使う管理ファイルとそれより新しいもの、データファイル、目録（.avro）、
          Trino に無い表（消した表の残り）のファイル（数だけログに出す）

★ほかの処理を止めないために★
  ・重い flow（compaction・dqx のメンテナンス）が動いている間は待つ。普段のパイプラインや取り込みとは並行して進める
  ・1回に消すのは batch_size 個（既定100）。毎回 pause_seconds 休む。遅くなったら休みを延ばし、ひどく遅ければ打ち切る
  ・表ごとに「通し番号いくつまで消したか」を Prefect Variable `iceberg_metadata_purge_state` に残し、次の回は続きから

実行（最初は数えるだけ → 1表・100個だけ消す）:
  uv run prefect deployment run 'Iceberg Old Metadata Purge/life_iceberg_metadata_purge'
  uv run prefect deployment run 'Iceberg Old Metadata Purge/life_iceberg_metadata_purge' --param limit_tables=1 --param max_files=100 --param dry_run=false
"""

from __future__ import annotations

import datetime
import gzip
import re
import time
from collections import defaultdict

import boto3
from botocore.config import Config
from prefect import flow
from prefect.blocks.system import Secret
from prefect.variables import Variable

from common.trino_api import TrinoAPI

TRINO = TrinoAPI(host="trino.mynet", port=80, user="tig", catalog="iceberg")
STATE_VAR = "iceberg_metadata_purge_state"
DEFAULT_SCHEMAS = ["life_silver", "life_gold", "dqx"]
KEYS_BUCKET = "iceberg"
KEYS_OBJECT = "_maintenance/metadata_keys.tsv.gz"
METADATA_NAME = re.compile(r"^(\d{5,})-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.metadata\.json$")
S3_PATH = re.compile(r"^s3a?://([^/]+)/(.+)$")
LONG_RUNNING_SECONDS = 3600     # これより長く動いている flow は常駐ものとみなして待たない
# 待つ「重い」flow（MinIO の一覧を大量に取るもの）。普段のパイプラインや取り込みとは並行して進める
HEAVY_FLOWS = {"Iceberg Compaction", "Iceberg Reclaim Catch-up", "iceberg-maintenance", "iceberg_maintenance"}
SLOW_SECONDS = 20               # 1回の削除がこれより遅ければ休みを延ばす
TOO_SLOW_SECONDS = 120          # これより遅ければその回は打ち切る


class TooSlow(RuntimeError):
    pass



def _s3():
    endpoint = Variable.get("minio-endpoint", default="http://minio.mynet")
    try:
        ak = Secret.load("minio-iceberg-access-key").get()
        sk = Secret.load("minio-iceberg-secret-key").get()
    except Exception:  # noqa: BLE001 - ブロックが無い
        print("minio-iceberg-* が無いので minio-life-dashboard-* の鍵を使う")
        ak = Secret.load("minio-life-dashboard-access-key").get()
        sk = Secret.load("minio-life-dashboard-secret-key").get()
    cfg = Config(connect_timeout=10, read_timeout=300, retries={"max_attempts": 2, "mode": "standard"})
    return boto3.client("s3", endpoint_url=endpoint, aws_access_key_id=ak, aws_secret_access_key=sk, config=cfg)


def _tables(schemas: list[str]) -> list[tuple[str, str]]:
    schema_list = ", ".join(f"'{s}'" for s in schemas)
    df = TRINO.execute_query(
        "SELECT table_schema, table_name FROM iceberg.information_schema.tables "
        f"WHERE table_schema IN ({schema_list}) AND table_type = 'BASE TABLE' ORDER BY 1, 2"
    )
    return [(r.table_schema, r.table_name) for r in df.itertuples()]


def _version(path: str) -> int | None:
    m = METADATA_NAME.match(path.rsplit("/", 1)[-1])
    return int(m.group(1)) if m else None


def _table_info(schema: str, table: str) -> dict | None:
    """表の bucket・metadata/ の場所・残す境目の通し番号。Iceberg の表でなければ None。"""
    try:
        loc = TRINO.execute_query(
            f'SELECT value FROM "{schema}"."{table}$properties" WHERE key = \'location\''
        ).iloc[0]["value"]
        log = TRINO.execute_query(f'SELECT file FROM "{schema}"."{table}$metadata_log_entries"')
    except Exception as e:  # noqa: BLE001 - Hive の外部テーブル・dbt の一時表など
        print(f"  skip {schema}.{table}: {str(e)[:120]}")
        return None
    versions = [v for v in (_version(f) for f in log["file"]) if v is not None]
    m = S3_PATH.match(loc.rstrip("/"))
    if not versions or not m:
        print(f"  skip {schema}.{table}: metadata-log / location を読めない")
        return None
    return {"bucket": m.group(1), "prefix": f"{m.group(2)}/metadata/", "keep_from": min(versions)}


def _load_keys(s3) -> tuple[dict[str, list[tuple[int, str, float]]], datetime.datetime]:
    """nas01 で作ったキー一覧を読む。{metadata/ の prefix: [(通し番号, キー, 更新時刻), ...]} と、その一覧の作成時刻。"""
    obj = s3.get_object(Bucket=KEYS_BUCKET, Key=KEYS_OBJECT)
    made = obj["LastModified"]
    text = gzip.decompress(obj["Body"].read()).decode("utf-8")
    by_prefix: dict[str, list] = defaultdict(list)
    for line in text.splitlines():
        parts = line.split("\t")
        if len(parts) != 2:
            continue
        key, mtime = parts[0].strip(), parts[1].strip()
        v = _version(key)
        if v is None or "/metadata/" not in key:
            continue
        prefix = key.rsplit("/", 1)[0] + "/"
        by_prefix[prefix].append((v, key, float(mtime)))
    for lst in by_prefix.values():
        lst.sort()
    return by_prefix, made


# ---------------------------------------------------------------- ほかの flow を待つ

def _busy_runs(my_id: str | None, heavy_only: bool = False) -> list[str]:
    """今動いている（1時間未満の）ほかの flow run を「flow名/run名」で返す。heavy_only なら HEAVY_FLOWS だけ。"""
    from prefect.client.orchestration import get_client
    from prefect.client.schemas.filters import FlowRunFilter, FlowRunFilterState, FlowRunFilterStateType
    from prefect.client.schemas.objects import StateType

    now = datetime.datetime.now(datetime.timezone.utc)
    with get_client(sync_client=True) as c:
        runs = c.read_flow_runs(flow_run_filter=FlowRunFilter(
            state=FlowRunFilterState(type=FlowRunFilterStateType(any_=[StateType.RUNNING]))))
        out = []
        names: dict = {}
        for r in runs:
            if str(r.id) == str(my_id):
                continue
            if r.start_time and (now - r.start_time).total_seconds() > LONG_RUNNING_SECONDS:
                continue
            if r.flow_id not in names:
                try:
                    names[r.flow_id] = c.read_flow(r.flow_id).name
                except Exception:  # noqa: BLE001
                    names[r.flow_id] = "?"
            fname = names[r.flow_id]
            if heavy_only and fname not in HEAVY_FLOWS:
                continue
            out.append(f"{fname}/{r.name}")
    return out


class Pacer:
    """ほかの flow が動いていれば待ち、遅くなったら休みを延ばす。"""

    def __init__(self, deadline: float, pause: float):
        from prefect.runtime import flow_run
        self.my_id = flow_run.id
        self.deadline = deadline
        self.base_pause = pause
        self.pause = pause
        self.waited = 0.0

    def time_left(self) -> bool:
        return time.monotonic() < self.deadline

    def wait_idle(self, heavy_only: bool = True, max_full_wait: float = 900) -> bool:
        """ほかの flow が止むまで待つ。時間切れなら False。

        heavy_only=True なら重い flow（HEAVY_FLOWS）だけ待つ。False（全部待つ）でも、max_full_wait 秒待っても
        空かなければ（パイプラインが途切れない時間帯）、重い flow だけ待つのに切り替える。
        """
        last: set[str] = set()
        last_log = 0.0
        t_start = time.monotonic()
        while self.time_left():
            if not heavy_only and time.monotonic() - t_start > max_full_wait:
                print(f"    {int(max_full_wait / 60)}分待っても空かないので、重い flow だけ待って進める")
                heavy_only = True
            try:
                busy = _busy_runs(self.my_id, heavy_only)
            except Exception as e:  # noqa: BLE001 - API が見えないときは安全側で少し待つ
                print(f"    Prefect API を読めない（30秒待つ）: {str(e)[:100]}")
                busy = ["?"]
            if not busy:
                return True
            # 待つ相手が変わったとき・5分ごとに、何を待っているかを出す
            if set(busy) != last or time.monotonic() - last_log > 300:
                what = "重い flow" if heavy_only else "ほかの flow（一覧を取るので全部）"
                print(f"    {what}が動いているので待つ: {', '.join(busy[:5])}（待ち累計 {int(self.waited / 60)}分）")
                last, last_log = set(busy), time.monotonic()
            time.sleep(20)
            self.waited += 20
        return False

    def observe(self, seconds: float, what: str):
        if seconds > TOO_SLOW_SECONDS:
            raise TooSlow(f"{what} に {seconds:.0f}秒かかったので今回は打ち切る")
        if seconds > SLOW_SECONDS:
            self.pause = min(self.pause * 2, 120)
            print(f"    {what} が遅い（{seconds:.0f}秒）→ 休みを {self.pause:.0f}秒に")
        elif self.pause > self.base_pause:
            self.pause = max(self.base_pause, self.pause / 2)
        time.sleep(self.pause)


# ---------------------------------------------------------------- 本体

def _purge_table(s3, pacer: Pacer, info: dict, keys: list[tuple[int, str, float]], st: dict,
                 dry_run: bool, min_age_hours: float, batch_size: int, max_files: int | None, save) -> int:
    """st: {"done_upto": 消し終えた通し番号, "deleted": 消した数, "status": ...}。消した（数えた）数を返す。"""
    cutoff = time.time() - min_age_hours * 3600
    done_upto = st.get("done_upto", -1)
    todo = [(v, k) for v, k, mt in keys if done_upto < v < info["keep_from"] and mt < cutoff]
    if max_files is not None:
        todo = todo[:max_files]
    if not todo:
        st["status"] = "done"
        return 0
    if dry_run:
        print(f"    消す対象 {len(todo)}個（通し番号 {todo[0][0]}〜{todo[-1][0]}）")
        return len(todo)
    n = 0
    for i in range(0, len(todo), batch_size):
        if not pacer.wait_idle():
            break
        chunk = todo[i:i + batch_size]
        t0 = time.monotonic()
        res = s3.delete_objects(Bucket=info["bucket"],
                                Delete={"Objects": [{"Key": k} for _, k in chunk], "Quiet": True})
        errs = res.get("Errors") or []
        if errs:
            print(f"    削除エラー {len(errs)}件（例: {errs[0]}）。この表は止める")
            st["status"] = "error"
            save()
            break
        n += len(chunk)
        st["deleted"] = st.get("deleted", 0) + len(chunk)
        st["done_upto"] = chunk[-1][0]
        save()
        if (i // batch_size) % 10 == 0:
            print(f"    {st['deleted']}個 消した（通し番号 {chunk[-1][0]} まで・1回 {time.monotonic() - t0:.1f}秒）")
        pacer.observe(time.monotonic() - t0, f"{len(chunk)}個の削除")
    else:
        if max_files is None or len(todo) < max_files:
            st["status"] = "done"
    return n


@flow(name="Iceberg Old Metadata Purge", log_prints=True, timeout_seconds=12 * 3600)
def metadata_purge_flow(dry_run: bool = True, schemas: list[str] | None = None,
                        max_hours: float = 5.0, min_age_hours: float = 24.0,
                        limit_tables: int | None = None, max_files: int | None = None,
                        batch_size: int = 100, pause_seconds: float = 2.0):
    """dry_run: 数えるだけ（消さない）。max_files: この回で消す上限の個数。limit_tables: 古い管理ファイルが多い表から何表だけやるか。"""
    started = time.monotonic()
    pacer = Pacer(started + max_hours * 3600, pause_seconds)
    state = {k: v for k, v in (Variable.get(STATE_VAR, default={}) or {}).items()
             if isinstance(v, dict) and "done_upto" in v}   # 前の版の記録は使わない
    s3 = _s3()
    by_prefix, made = _load_keys(s3)
    age_h = (datetime.datetime.now(datetime.timezone.utc) - made).total_seconds() / 3600
    print(f"=== 古い metadata.json の削除 {'（数えるだけ）' if dry_run else '（本番）'} ===")
    print(f"キー一覧: {sum(len(v) for v in by_prefix.values())}個・{len(by_prefix)}フォルダ（{age_h:.0f}時間前に作成）")

    infos = []
    seen_prefixes = set()
    for schema, table in _tables(schemas or DEFAULT_SCHEMAS):
        k = f"{schema}.{table}"
        info = _table_info(schema, table)
        if not info:
            continue
        if info["bucket"] != KEYS_BUCKET:
            print(f"  skip {k}: {info['bucket']} バケットはキー一覧に無い")
            continue
        seen_prefixes.add(info["prefix"])
        if state.get(k, {}).get("status") in ("done", "error"):
            continue
        keys = by_prefix.get(info["prefix"], [])
        n_old = sum(1 for v, _, _ in keys if v < info["keep_from"])
        if n_old:
            infos.append((k, info, keys, n_old))
    infos.sort(key=lambda x: -x[3])

    # Trino に無い表（消した表の残りなど）は消さない。数だけ出す
    others = sorted(((len(v), p) for p, v in by_prefix.items() if p not in seen_prefixes), reverse=True)
    if others:
        print(f"対象の表に当たらないフォルダ（消した表の残り・対象外のスキーマなど。消さない）: "
              f"{len(others)}個・計 {sum(n for n, _ in others)}ファイル")
        for n, p in others[:10]:
            print(f"    {n:>7}  {p}")
    print("消す候補（表ごと）:")
    for k, info, _, n_old in infos[:20]:
        print(f"    {n_old:>7}  {k}（通し番号 {info['keep_from']} より前）")
    print(f"    合計 {sum(x[3] for x in infos)}個 / {len(infos)}表")
    if limit_tables:
        infos = infos[:limit_tables]

    def save():
        Variable.set(STATE_VAR, state, overwrite=True)

    total = 0
    left = max_files
    for k, info, keys, _ in infos:
        if not pacer.time_left() or (left is not None and left <= 0):
            print(f"⏸  今回はここまで（{k} から次回）")
            break
        st = state.setdefault(k, {"deleted": 0, "status": "running"}) if not dry_run else dict(state.get(k) or {})
        t0 = time.monotonic()
        before = st.get("deleted", 0)
        try:
            n = _purge_table(s3, pacer, info, keys, st, dry_run, min_age_hours, batch_size, left, save)
        except TooSlow as e:
            # 打ち切る前の削除は記録済み。合計にも数える
            total += st.get("deleted", 0) - before
            print(f"⏸  {e}")
            break
        total += n
        if left is not None:
            left -= n
        if not dry_run:
            print(f"  {k}: 削除 {n}個（累計 {st.get('deleted', 0)}個）状態 {st.get('status')}  {int(time.monotonic() - t0)}s")
            save()
    mins = int((time.monotonic() - started) / 60)
    print(f"=== 合計 {'数えた' if dry_run else '削除'} {total}個  {mins}分（うち待ち {int(pacer.waited / 60)}分）===")
    return {"files": total, "minutes": mins}


if __name__ == "__main__":
    metadata_purge_flow()
