import json
from datetime import date, datetime, timedelta
from typing import Optional
from zoneinfo import ZoneInfo

from prefect import flow, task
from prefect.artifacts import create_markdown_artifact
from prefect.blocks.system import Secret

from asken_exporter import session_store
from asken_exporter.asken_scraper import AskenScraper, AskenVerificationRequired
from common.storage_tasks import save_json_to_s3
from common.trino_tasks import create_external, sync_table_partition


@task(retries=2, retry_delay_seconds=60, name="Fetch Asken Credentials")
def get_credentials() -> tuple[str, str]:
    """
    PrefectのSecret Blockからあすけんの認証情報を安全に取得する。
    """
    email = Secret.load("asken-email").get()
    password = Secret.load("asken-password").get()
    return email, password


# retries は付けない: ログインの再試行は確認メールを増やすだけなので。
@task(name="Scrape Asken Daily Data")
def scrape_asken_data(email: str, password: str, target_dates: list[date]) -> dict:
    """
    保存済み cookie で1回だけログインし、対象日をまとめて取得する。
    戻り値: {"YYYY-MM-DD": データ dict または None（失敗）}
    """
    saved_cookies = session_store.load_cookies()
    print(f"保存済み cookie: {len(saved_cookies)} 個")
    scraper = AskenScraper(email, password, cookies=saved_cookies)

    try:
        how = scraper.ensure_login()
    except AskenVerificationRequired as e:
        session_store.set_block(str(e))
        create_markdown_artifact(
            key="asken-login-challenge",
            description="あすけんのログインで出た確認の画面（入力値とメールアドレスは伏せてある）",
            markdown=f"URL: `{e.page_url}`\n\n```html\n{e.page_html[:60000]}\n```",
        )
        raise RuntimeError(
            f"{e} 以後の実行はあすけんにアクセスせずに終わります。"
            "save_cookies.py で cookie を入れ直すと再開します。"
        ) from e
    except PermissionError as e:
        # パスワードが通らないときも、繰り返すとアカウントが止められうるので止める
        session_store.set_block(str(e))
        raise
    print(f"ログイン方法: {how}")

    results: dict = {}
    for d in target_dates:
        print(f"--- 📅 {d} のデータを取得中 ---")
        try:
            results[d.isoformat()] = scraper.fetch_daily_data(d)
        except Exception as e:
            # 片方の日付がコケてももう片方は処理させる
            print(f"❌ {d} の取得中にエラーが発生: {e}")
            results[d.isoformat()] = None

    # サーバ側で cookie が更新されていれば書き戻す（次回もパスワードなしで入るため）
    new_cookies = scraper.export_cookies()
    if session_store.cookies_differ(saved_cookies, new_cookies):
        session_store.save_cookies(new_cookies)
        print(f"cookie を保存しました（{len(new_cookies)} 個）")
    return results


@flow(name="Life Metrics: Asken Exporter", log_prints=True)
def asken_flow(target_date: Optional[date] = None):
    """
    あすけんデータ取得のメインフロー。
    スケジュール実行時は引数なしで呼ばれ、「昨日」と「今日」のデータを取得する。
    """
    block = session_store.get_block()
    if block:
        # 確認コードなどで止めている間は、あすけんにアクセスしない（通知は最初の失敗の1回だけ）
        print(
            f"⏸ あすけんのログインを止めています（{block.get('since')}〜: {block.get('reason')}）。"
            "save_cookies.py で cookie を入れ直すと再開します。今回はスキップします。"
        )
        return

    # 取得対象の日付リストを作成
    target_dates: list[date] = []
    if target_date:
        target_dates.append(target_date)
    else:
        jst_now = datetime.now(ZoneInfo("Asia/Tokyo"))
        today = jst_now.date()
        target_dates.extend([today - timedelta(days=1), today])
    print(
        f"対象日付: {[d.strftime('%Y-%m-%d') for d in target_dates]} のあすけんデータ抽出を開始..."
    )

    # 認証情報の取得
    email, password = get_credentials()
    results = scrape_asken_data(email, password, target_dates)

    has_error = False
    for date_str, raw_data in results.items():
        if raw_data is None:
            has_error = True
            continue
        if raw_data:
            # S3への保存 (ファイル名に日付が入るので上書きの心配はない)
            save_json_to_s3(
                data=json.dumps(raw_data, ensure_ascii=False) + "\n",
                prefix=f"asken/raw/dt={date_str}",
                file_name="data.jsonl",
            )
        else:
            print(f"⚠️ {date_str} のデータが空だったためスキップ")
    if has_error:
        raise RuntimeError("⚠️ 一部の日付の処理でエラーが発生")

    create_external(system_name="asken")
    sync_table_partition(table_name="asken_external")

    print("✅ 全ての対象日の処理が完了")


if __name__ == "__main__":
    # ローカルテスト用
    asken_flow()
