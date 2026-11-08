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


# gold は10分ごとの run では7日分だけ作り直す（速さのため）。silver は14日分作り直すので、
# 8〜14日前の silver が後から直っても gold に伝わらず、古い値のまま残っていた
# （2026-11-08: スマホ解錠の日次マートで74日分が古い計算のまま、深夜の解錠が0回扱い）。
# 1日1回だけ silver と同じ14日分を作り直して、取り残しを防ぐ。
GOLD_DAYS_FAST = 7
GOLD_DAYS_DAILY = 14
GOLD_DAILY_HOUR_JST = 5  # この時刻以降の最初の run で1回
GOLD_DAILY_VARIABLE = "dbt_gold_wide_last_date"


def _gold_reprocess_days() -> int:
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from prefect.variables import Variable

    now = datetime.now(ZoneInfo("Asia/Tokyo"))
    today = now.date().isoformat()
    try:
        last = Variable.get(GOLD_DAILY_VARIABLE, default="")
        if now.hour >= GOLD_DAILY_HOUR_JST and last != today:
            return GOLD_DAYS_DAILY  # 済みの印は build が通ってから付ける（_mark_gold_daily_done）
    except Exception as e:  # noqa: BLE001 - Variable が読めなくても通常の run は止めない
        print(f"{GOLD_DAILY_VARIABLE} を読めなかった（今回は{GOLD_DAYS_FAST}日分）: {e}")
    return GOLD_DAYS_FAST


def _mark_gold_daily_done() -> None:
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from prefect.variables import Variable

    try:
        Variable.set(GOLD_DAILY_VARIABLE, datetime.now(ZoneInfo("Asia/Tokyo")).date().isoformat(), overwrite=True)
    except Exception as e:  # noqa: BLE001
        print(f"{GOLD_DAILY_VARIABLE} を書けなかった（次の run でもう一度14日分を作る）: {e}")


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

    silver_vars = ["--vars", f"reprocess_days: {reprocess_days}"] if reprocess_days else []
    gold_days = reprocess_days or _gold_reprocess_days()
    gold_vars = ["--vars", f"reprocess_days: {gold_days}"]
    print(f"gold reprocess_days = {gold_days}")

    print("STEP 1: Building Silver & Intermediate layers...")
    _dbt_build_with_retry(["--select", "models/silver", "models/intermediate", *silver_vars])

    print("STEP 2: Building Gold layer...")
    _dbt_build_with_retry(["--select", "models/gold", *gold_vars])
    if not reprocess_days and gold_days == GOLD_DAYS_DAILY:
        _mark_gold_daily_done()


if __name__ == "__main__":
    main_data_flow()
