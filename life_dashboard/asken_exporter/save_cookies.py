"""
ブラウザで手動ログインして、その cookie を Prefect Secret "asken-cookies" に保存する。
あすけんが確認コード（メール）を求めてきて、取り込みが止まったときに使う。

使い方（Mac、life_dashboard ディレクトリで。Prefect の接続先はいつもの deploy と同じ）:
  # 初回だけ: playwright 用のブラウザを入れる
  uv run --with playwright playwright install chromium
  # 実行
  uv run --with playwright python -m asken_exporter.save_cookies

流れ:
  1. ブラウザが開くので、あすけんにログインする
     （「ログインしたままにする」にチェック。確認コードを聞かれたらメールのコードを入れる）
  2. ログインできたらターミナルで Enter
  3. 取り込みと同じ requests で、その cookie で入れるかを確かめてから保存し、
     「止めている」印（Variable asken_login_blocked）を消す
"""

import sys
from urllib.parse import urlparse

from playwright.sync_api import sync_playwright

from asken_exporter import session_store
from asken_exporter.asken_scraper import AskenScraper


def grab_cookies_from_browser() -> list[dict]:
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=False)
        # 取り込みと同じ User-Agent にして、同じ端末に見えるようにする
        context = browser.new_context(user_agent=AskenScraper.USER_AGENT, locale="ja-JP")
        page = context.new_page()
        page.goto(AskenScraper.LOGIN_URL)
        print("開いたブラウザで、あすけんにログインしてください。")
        print("（「ログインしたままにする」にチェック。確認コードを聞かれたらメールのコードを入力）")
        input("ログインできたら、ここで Enter を押してください > ")

        page.goto(f"{AskenScraper.BASE_URL}/wsp/advice")
        if urlparse(page.url).path.startswith("/login"):
            browser.close()
            sys.exit("まだログインできていないようです。保存せずに終わります。")

        cookies = [c for c in context.cookies() if c["domain"].lstrip(".").endswith("asken.jp")]
        browser.close()

    return [
        {
            "name": c["name"],
            "value": c["value"],
            "domain": c["domain"],
            "path": c.get("path") or "/",
            # playwright はセッション cookie を -1 で返す
            "expires": None if c.get("expires", -1) in (-1, None) else int(c["expires"]),
            "secure": bool(c.get("secure", False)),
        }
        for c in cookies
    ]


def main() -> None:
    cookies = grab_cookies_from_browser()
    print(f"ブラウザから cookie を {len(cookies)} 個取得しました。")

    # 取り込みと同じ requests で入れるかを確かめる（パスワードは送らない）
    scraper = AskenScraper("cookie-check", "cookie-check", cookies=cookies)
    if not scraper.check_session():
        sys.exit("この cookie では取り込み側から入れませんでした。保存せずに終わります。")

    # 確認の通信でサーバが cookie を更新していることがあるので、その後の状態を保存する
    session_store.save_cookies(scraper.export_cookies())
    print(f'Prefect Secret "{session_store.COOKIE_SECRET}" に保存しました。')
    if session_store.clear_block():
        print(f'"{session_store.BLOCK_VAR}" を消しました。次の回から取り込みが再開します。')


if __name__ == "__main__":
    main()
