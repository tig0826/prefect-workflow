from bs4 import BeautifulSoup
from datetime import datetime, timedelta
import re
import time
from zoneinfo import ZoneInfo

from prefect import flow, task

from common.session_cookies import reuse_session
from common.discord_notify import send_to_discord


# 細胞（魔因細胞・閃魔細胞とそのかけら）の出品とみなす記述。
# 「細胞」で検索すると、細胞狩り向けの装備・家具の宣伝なども引っかかるため、送信前にこれで絞る。
# 「細胞」の後ろがこれらの語なら、出品ではない言及として数えない
# （細胞狩り、細胞に飽きた、細胞を集める、魔因細胞が儲かる、魔因細胞と同時に、魔因細胞のおともに 等）。
_NOT_LISTING = r"(?!狩|に|を|が|と同時|の?おとも|の?お供)"
CELL_LISTING_RE = re.compile(
    rf"(魔因|閃魔)細胞{_NOT_LISTING}"  # 魔因細胞・閃魔細胞（「のかけら」も含む）
    r"|細胞の?(かけら|欠片)"  # 細胞かけら
    r"|細胞類|細胞[0-9０-９二２]種"  # 細胞類・細胞2種類
    rf"|細胞{_NOT_LISTING}[\s　:：@＠（(×xX]*(単価)?[\s　]*[0-9０-９]"  # 細胞98500G・細胞@100 等
)


def is_cell_listing(text):
    u"""日誌のタイトル＋本文が細胞の出品にあたるか"""
    return CELL_LISTING_RE.search(text) is not None


class DQXDiarySearch:
    def __init__(self):
        # セッションを再利用
        self.session = reuse_session()

    def fetch_body(self, link):
        u"""
        日誌の詳細ページから本文の全文を取る。
        検索結果一覧の本文（txt_comment）は先頭70字ほどで切れているため、判定には全文を使う。
        取れなかった場合は None を返す。
        """
        try:
            resp = self.session.get(link)
            resp.raise_for_status()
        except Exception as e:
            print(f"本文の取得に失敗: {link} ({e})")
            return None
        soup = BeautifulSoup(resp.content, 'html.parser')
        el = soup.find(class_="letter_body")
        return el.get_text(" ", strip=True) if el else None

    def search_diary(self, category_num, search_word):
        u"""
        冒険者の広場の日記を検索する
        category_num: カテゴリ番号。モーモンバザーは12
        search_word: 検索ワード
        """
        base_url = "https://hiroba.dqx.jp"
        url = f"{base_url}/sc/diary/pub/search/"
        self.session.headers.update({
            "User-Agent": "Mozilla/5.0",
            "Referer": f"{base_url}/sc/diary/pub/list?diaryCategory={category_num}",
        })
        payload = {
            "diarySearchWord": search_word,
            "diaryCategory": category_num,
        }
        resp = self.session.post(url, data=payload)
        soup = BeautifulSoup(resp.content, 'html.parser')
        diary_list = soup.find_all(class_="thread_article")
        # 直近10分の記事を抽出して表示
        valid_diaries = []
        # 10分前の時刻を計算
        JST = ZoneInfo("Asia/Tokyo")
        now = datetime.now(JST)
        boundary = now.replace(second=0, microsecond=0,
                               minute=(now.minute // 10) * 10)
        window_start = boundary - timedelta(minutes=10)
        window_end   = boundary
        for diary in diary_list:
            tl = diary.find(class_="title_diary")
            title = tl.text.strip()
            link = base_url + tl.a['href']
            author = diary.find(class_="txt_name").text.strip()
            t = diary.find(class_="threadlist_catday").get_text(" ", strip=True)
            m = re.search(r"\d{4}[-/]\d{2}[-/]\d{2}[ T]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?", t)
            dt_str = m.group(0) if m else None
            date = datetime.fromisoformat(dt_str.replace(" ", "T")).replace(tzinfo=JST)
            content = diary.find(class_="txt_comment").text.strip()
            if window_start <= date < window_end:
                # 最新の10分以内の記事のみ表示
                valid_diary = {
                               "title": title,
                               "link": link,
                               "author": author,
                               "posting_time": date,
                               "content": content
                               }
                # 判定用の全文。取れなければ一覧の抜粋で判定する
                valid_diary["body"] = self.fetch_body(link) or content
                valid_diaries.append(valid_diary)
        return valid_diaries


@task(retries=10, retry_delay_seconds=5, log_prints=True)
def search_diary():
    dqx_diary_search = DQXDiarySearch()
    diaries = dqx_diary_search.search_diary(category_num=12, search_word="細胞")
    for diary in diaries:
        if not is_cell_listing(diary["title"] + " " + diary["body"]):
            print(f"細胞の出品ではないため通知しない: {diary['title']} {diary['link']}")
            continue
        title = diary["title"]
        link = diary["link"]
        author = diary["author"]
        date = diary["posting_time"].strftime("%Y-%m-%d %H:%M")
        content = diary["content"]
        message = f"Title: {title}\nLink: {link}\nAuthor: {author}\nDate: {date}\n{content}\n{'-'*40}"
        send_to_discord(message, discord_webhook_url_name="discord-webhook-url-momon-bazzar")


@flow(name="get_momon_bazzar", log_prints=False)
def get_momon_bazzar():
    time.sleep(1.5)
    search_diary()

