import json
from datetime import date, datetime, timedelta
from typing import Optional
from zoneinfo import ZoneInfo

from prefect import flow, task

from aw_exporter.aw_scraper import ActivityWatchScraper
from common.storage_tasks import connect_s3_client, save_json_to_s3
from common.trino_tasks import create_external, sync_table_partition


# scraper 側は AW の全バケットを動的に取得して bronze に保存しているため、
# ここに並べるのは「Trino の外部テーブルとして登録するもの」だけ。
# 未登録のバケットは S3 にデータがあっても SQL から見えない点に注意。
#
# 除外しているバケット（2026-08-27 時点で直近30日0件の死んだバケット）:
#   aw-watcher-window_tig.local / aw-watcher-afk_tig.local / aw-stopwatch
REGISTERED_BUCKETS = [
    "aw-watcher-afk_A1002995.local",
    "aw-watcher-afk_tignoMacBook-Pro.local",
    "aw-watcher-android-test",
    "aw-watcher-android-unlock",
    # 2026-08-27 追加。bronze には元々溜まっていたが外部テーブル未登録で
    # SQL から見えていなかった。media.playback は「前面にあった」と
    # 「実際に再生していた」の区別、web.tab.current は BROWSING の中身
    # （現状 1.9h/日が内容不明）を開けるため AI FB の材料として重要。
    "aw-watcher-android-media",
    "aw-watcher-android-web-chrome",
    "aw-watcher-window_A1002995.local",
    "aw-watcher-window_tignoMacBook-Pro.local",
    "aw-watcher-window_DESKTOP-O8TFAG0",
    "aw-watcher-afk_DESKTOP-O8TFAG0",
]


# データが届く前から登録しておく端末（2026-11-10: 会社の新しい PC。旧 A1002995 は 11/5 で故障）。
# バケット名は届くまで確定しない（実際は「<ID>-<所属>-<氏名>-<機種>.local」のように後ろが付いた）ので、
# 「aw-watcher-<種類>_<ID>」で始まるものを bronze から探して使う。
# 外部テーブル名は後ろを落として aw_<種類>_<ID>_external に固定する（氏名などをテーブル名・コードに出さない）。
# 届いていない間は外部テーブルを作らない（Trino は存在しない場所を external_location にできない）。
# silver 側（aw_window_events / aw_afk_events）もテーブルが無い間は読み飛ばす。
EXPECTED_HOSTS = ["A1103042"]


def list_bronze_buckets() -> set[str]:
    """bronze の aw/ 直下にあるバケット名（= aw/<バケット名>/dt=...）。"""
    s3, bucket = connect_s3_client()
    names: set[str] = set()
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix="aw/", Delimiter="/"):
        for cp in page.get("CommonPrefixes") or []:
            names.add(cp["Prefix"][len("aw/"):].rstrip("/"))
    return names


def registered_buckets(available: set[str] | None = None) -> list[str]:
    """外部テーブルとして登録するバケット。REGISTERED_BUCKETS ＋ 届き始めた EXPECTED_HOSTS の分。"""
    out = list(REGISTERED_BUCKETS)
    if available is None:
        try:
            available = list_bronze_buckets()
        except Exception as e:  # noqa: BLE001 - 一覧が取れなくても既存の登録は止めない
            print(f"bronze のバケット一覧を取れなかった（新しい端末の登録は次回）: {e}")
            available = set()
    for host in EXPECTED_HOSTS:
        for kind in ("window", "afk"):
            found = sorted(n for n in available if n.startswith(f"aw-watcher-{kind}_{host}"))
            if len(found) > 1:
                # 同じテーブル名に2つの場所は割り当てられない。古い方（先頭）だけ使う
                print(f"⚠️ {host} の {kind} バケットが複数ある。{found[0]} だけを登録する: {found}")
            if found and found[0] not in out:
                out.append(found[0])
    return out


def bucket_to_table_name(bucket_name: str) -> str:
    """AW のバケット ID を bronze の外部テーブル名に変換する。

    例: aw-watcher-android-web-chrome -> aw_android_web_chrome_external
        aw-watcher-afk_A1002995.local -> aw_afk_a1002995_external
    """
    for host in EXPECTED_HOSTS:
        for kind in ("window", "afk"):
            if bucket_name.startswith(f"aw-watcher-{kind}_{host}"):
                return f"aw_{kind}_{host.lower()}_external"
    clean_name = bucket_name.replace("aw-watcher-", "")
    if clean_name.endswith(".local"):
        clean_name = clean_name[:-6]
    clean_name = f"aw_{clean_name}".replace("-", "_").lower()
    return f"{clean_name}_external"


def bronze_prefix(bucket_name: str, target_date: date) -> str:
    """bronze 上のパーティションプレフィックス。bucket 名がそのままテーブル名。"""
    return f"aw/{bucket_name}/dt={target_date.strftime('%Y-%m-%d')}"


def events_to_jsonl(events: list) -> str:
    return "\n".join(json.dumps(e, ensure_ascii=False) for e in events) + "\n"


@task(retries=2, retry_delay_seconds=300, name="Scrape ActivityWatch Daily Data")
def scrape_aw_data(target_date: date) -> dict:
    """AWから指定日のデータをスクレイピングする"""
    scraper = ActivityWatchScraper(target_url="http://aw.mynet")
    return scraper.fetch_daily_data(target_date)


@flow(name="Life Metrics: ActivityWatch Exporter", log_prints=True)
def aw_flow(target_date: Optional[date] = None):
    """
    ActivityWatchデータ取得のメインフロー。
    スケジュール実行時は引数なしで呼ばれる。
    """
    target_dates: list[date] = []
    if target_date:
        target_dates.append(target_date)
    else:
        jst_now = datetime.now(ZoneInfo("Asia/Tokyo"))
        today = jst_now.date()
        target_dates.extend([today - timedelta(days=1), today])
    print(
        f"対象日付: {[d.strftime('%Y-%m-%d') for d in target_dates]} のFitbitデータ抽出を開始..."
    )

    has_error = False
    # スクレイピング実行
    for d in target_dates:
        print(f"---{d} のデータを処理中 ---")
        try:
            # スクレイピング
            raw_data = scrape_aw_data(d)
            date_str = d.strftime("%Y-%m-%d")
            for bucket_name, events in raw_data.items():
                if not events:
                    continue  # 空のバケツは無視
                # バケツ名をそのままディレクトリ（テーブル）名として扱う
                save_json_to_s3(
                    data=events_to_jsonl(events),
                    prefix=bronze_prefix(bucket_name, d),
                    file_name="data.jsonl",
                )
                print(f"Bronze: [{bucket_name}] に {len(events)} 件のデータを保存完了")
        except Exception as e:
            # ループの中でキャッチすることで、片方の日付がコケてももう片方は処理させる
            print(f"{d} の処理中にエラーが発生: {e}")
            has_error = True
    if has_error:
        raise RuntimeError("一部の日付の処理でエラーが発生")
    for bucket_name in registered_buckets():
        aw_tablename = bucket_to_table_name(bucket_name)
        create_external(
            system_name="aw",
            params={"aw_tablename": aw_tablename, "aw_bucketname": bucket_name},
        )
        sync_table_partition(table_name=aw_tablename)

    print("✅ 全ての対象日の処理が完了")


if __name__ == "__main__":
    # ローカルテスト用
    aw_flow()
