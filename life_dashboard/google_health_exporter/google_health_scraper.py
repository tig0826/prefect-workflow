"""Google Health API から生データを取る。外部インフラ(Prefect等)に依存しない。

レガシー Fitbit Web API は 2026年9月に停止する。体重・体脂肪はそれより先に
配信が止まっていて（最後の実測は 2026-08-31）、アプリには値があるのに
レガシー API からは取れない状態だった。取得経路をここに移す。

**bronze には全ソース・全デバイスをそのまま保存する。**
同じ実測が最大3系統（GOOGLE_WEB_API / HEALTH_CONNECT / FITBIT_WEB_API）から
入り、歩数はさらに端末ごとに別レコードになる。どれを採用するかは silver 側の
判断なので、ここで捨てない。捨てると後から方針を変えるたびに再取り込みが必要に
なる（例: 時計の充電中の穴をスマホの歩数で埋めたくなった場合）。
"""

import json
import logging
import random
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional

logger = logging.getLogger(__name__)

# 一時的な失敗として待って取り直すステータス。Google Health API は 503 をときどき返す
# （11/1〜8 で53回。どれも数分後の実行では取れていた）。
RETRY_STATUS = {429, 500, 502, 503, 504}
MAX_RETRIES = 3  # 2, 4, 8秒（＋ゆらぎ）待つ


class TransientError(RuntimeError):
    """待って取り直しても取れなかった一時的な失敗（429/5xx・通信切れ）。"""


def _urlopen_with_retry(req: "urllib.request.Request", label: str) -> Any:
    """urlopen して JSON を返す。一時的な失敗は待って取り直す。

    諦めたときは RuntimeError（一時的なものは TransientError）を投げる。
    メッセージは従来どおり「<label> -> <code>」の形（401 の判定がこれを見ている）。
    """
    for attempt in range(MAX_RETRIES + 1):
        try:
            with urllib.request.urlopen(req, timeout=60) as res:
                raw = res.read()
                return json.loads(raw) if raw else None
        except urllib.error.HTTPError as e:
            body = e.read().decode(errors="replace")
            msg = f"{label} -> {e.code}\n{body[:1000]}"
            if e.code not in RETRY_STATUS:
                raise RuntimeError(msg) from e
            if attempt == MAX_RETRIES:
                raise TransientError(msg) from e
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            if attempt == MAX_RETRIES:
                raise TransientError(f"{label} -> {e}") from e
        wait = 2 ** (attempt + 1) + random.random()
        logger.warning(f"{label} が一時的に失敗。{wait:.0f}秒待って取り直す（{attempt + 1}/{MAX_RETRIES}）")
        time.sleep(wait)

API_BASE = "https://health.googleapis.com/v4"
TOKEN_URL = "https://oauth2.googleapis.com/token"

JST = "+09:00"

# (パス, filter 式の member, レスポンス JSON のキー, 日付の取り出し方)
#
# 絞り込みに使える項目はデータ型ごとに違う。2026-09-09 に実測で確認した結果:
#   weight / body-fat … sample_time.physical_time
#   steps             … interval.start_time
#   sleep             … interval.end_time のみ。start_time は
#                       INVALID_DATA_POINT_FILTER_DATA_TYPE_MEMBER で拒否される
#
# 睡眠を「終了時刻の日付」に寄せるのは、レガシー Fitbit の dateOfSleep
# （起きた日に紐づく）と同じ意味にするため。フィルタに使える項目と一致するので
# 都合もいい。
#
# ★2026-11-03: レガシー Fitbit Web API が 2026-10-30 に廃止された★
# （トークンの期限が切れた 11/3 9:30 JST から全取得が 410 で失敗）。
# 心拍・HRV・SpO2・呼吸数・皮膚温・活動系もここに移す。filter 項目と応答のキーは
# probe_data_types.py で 11/3 に実測確認したもの:
#   ・日次の集計型（daily-*）は `<型>.date` で絞る（日付だけの文字列）
#   ・1分刻みの区間型（distance / active-energy-burned / active-minutes など）は、
#     スマホ（MobileTrack）と時計の両方から1分ごとに入っていて量が多いので、
#     list ではなく dailyRollUp（1日ごとの合計）で取る
#   ・心拍は1秒単位で保存されているので、rollUp で1分ごとの平均・最大・最小にまとめて取る
#     （レガシーの intraday と同じ粒度）
#   ・exercise はどの filter 項目も拒否されるので、filter なしで新しい順に辿る
DATA_TYPES = [
    ("weight", "weight.sample_time.physical_time", "weight", "sample"),
    ("body-fat", "body_fat.sample_time.physical_time", "bodyFat", "sample"),
    ("steps", "steps.interval.start_time", "steps", "interval_start"),
    ("sleep", "sleep.interval.end_time", "sleep", "interval_end"),
    ("heart-rate-variability", "heart_rate_variability.sample_time.physical_time", "heartRateVariability", "sample"),
    ("daily-heart-rate-variability", "daily_heart_rate_variability.date", "dailyHeartRateVariability", "date"),
    ("daily-resting-heart-rate", "daily_resting_heart_rate.date", "dailyRestingHeartRate", "date"),
    ("daily-heart-rate-zones", "daily_heart_rate_zones.date", "dailyHeartRateZones", "date"),
    ("oxygen-saturation", "oxygen_saturation.sample_time.physical_time", "oxygenSaturation", "sample"),
    ("daily-oxygen-saturation", "daily_oxygen_saturation.date", "dailyOxygenSaturation", "date"),
    ("daily-respiratory-rate", "daily_respiratory_rate.date", "dailyRespiratoryRate", "date"),
    ("respiratory-rate-sleep-summary", "respiratory_rate_sleep_summary.sample_time.physical_time",
     "respiratoryRateSleepSummary", "sample"),
    ("daily-sleep-temperature-derivations", "daily_sleep_temperature_derivations.date",
     "dailySleepTemperatureDerivations", "date"),
    ("sedentary-period", "sedentary_period.interval.start_time", "sedentaryPeriod", "interval_start"),
    ("active-zone-minutes", "active_zone_minutes.interval.start_time", "activeZoneMinutes", "interval_start"),
    ("daily-vo2-max", "daily_vo2_max.date", "dailyVo2Max", "date"),
    ("exercise", None, "exercise", "interval_start"),
]

# 1日ごとの合計で取るもの（dailyRollUp）。bronze のキーは "daily-rollup:<型>"
DAILY_ROLLUP_TYPES = [
    "total-calories",
    "active-energy-burned",
    "active-minutes",
    "floors",
    "altitude",
    "distance",
]

# 1分ごとにまとめて取るもの（rollUp）。bronze のキーは "rollup:<型>"
MINUTE_ROLLUP_TYPES = ["heart-rate"]

# bronze に入るキーの全一覧（flow が保存するときに使う）
ALL_KEYS = (
    [k for k, _, _, _ in DATA_TYPES]
    + [f"daily-rollup:{t}" for t in DAILY_ROLLUP_TYPES]
    + [f"rollup:{t}" for t in MINUTE_ROLLUP_TYPES]
)


class GoogleHealthScraper:
    def __init__(
        self,
        client_id: str,
        client_secret: str,
        token_dict: dict,
        refresh_cb: Optional[Callable[[dict], None]] = None,
    ):
        """
        Args:
            client_id / client_secret: OAuth クライアント
            token_dict: refresh_token を含むトークン辞書
            refresh_cb: Google が refresh_token を差し替えてきた場合に呼ぶ。
                        通常は差し替わらないが、黙って古いものを持ち続けると
                        次回以降 invalid_grant で落ちるので保存経路を用意する。
        """
        self.client_id = client_id
        self.client_secret = client_secret
        self.token_dict = dict(token_dict)
        self.refresh_cb = refresh_cb
        self._access_token: Optional[str] = None
        # 直近の fetch_range で取れなかったもの。{キー: "transient" | "error"}
        self.errors: Dict[str, str] = {}

    # ------------------------------------------------------------------
    # HTTP
    # ------------------------------------------------------------------
    @staticmethod
    def _http(
        url: str,
        *,
        method: str = "GET",
        headers: Optional[dict] = None,
        form_body: Optional[dict] = None,
    ) -> Any:
        data = urllib.parse.urlencode(form_body).encode() if form_body else None
        h = dict(headers or {})
        if data:
            h["Content-Type"] = "application/x-www-form-urlencoded"
        req = urllib.request.Request(url, data=data, headers=h, method=method)
        return _urlopen_with_retry(req, f"{method} {url}")

    def _refresh_access_token(self) -> str:
        logger.info("access_token を再発行する")
        res = self._http(
            TOKEN_URL,
            method="POST",
            form_body={
                "client_id": self.client_id,
                "client_secret": self.client_secret,
                "refresh_token": self.token_dict["refresh_token"],
                "grant_type": "refresh_token",
            },
        )
        self._access_token = res["access_token"]
        # Google は通常 refresh_token を返さない（既存のものが有効なまま）。
        # 返してきたときだけ保存する。
        if res.get("refresh_token") and res["refresh_token"] != self.token_dict.get(
            "refresh_token"
        ):
            self.token_dict["refresh_token"] = res["refresh_token"]
            if self.refresh_cb:
                self.refresh_cb(self.token_dict)
        return self._access_token

    def _get(self, path: str, query: dict) -> Any:
        if not self._access_token:
            self._refresh_access_token()
        url = f"{API_BASE}{path}?{urllib.parse.urlencode(query)}"
        try:
            return self._http(url, headers={"Authorization": f"Bearer {self._access_token}"})
        except RuntimeError as e:
            if " -> 401" not in str(e):
                raise
            self._refresh_access_token()
            return self._http(url, headers={"Authorization": f"Bearer {self._access_token}"})

    # ------------------------------------------------------------------
    # 取得
    # ------------------------------------------------------------------
    def _list_all(self, data_type: str, member: Optional[str], lo: str, hi: str,
                  mode: str = "sample") -> List[dict]:
        """nextPageToken を辿って全件返す。

        辿らないと件数を大幅に取りこぼす。実測では30日分の歩数が
        1ページ目だけだと42件、全ページ辿ると13,559件だった。

        member が None の型（exercise）は filter が使えないので、新しい順に辿り、
        範囲より古いものしか無いページが来たら止める。
        """
        out: List[dict] = []
        token, pages = None, 0
        if mode == "date":
            lo, hi = lo[:10], hi[:10]
        expr = f'{member} >= "{lo}" AND {member} < "{hi}"' if member else None
        while True:
            # exercise / sleep は1ページ25件が上限。filter なしで 1000 を渡すと 500 が返る（11/3 実測）
            query = {"pageSize": 1000 if member else 25}
            if expr:
                query["filter"] = expr
            if token:
                query["pageToken"] = token
            res = self._get(f"/users/me/dataTypes/{data_type}/dataPoints", query)
            page_points = (res or {}).get("dataPoints") or []
            out.extend(page_points)
            token = (res or {}).get("nextPageToken")
            pages += 1
            if not token:
                break
            if not member:
                # filter なしで新しい順に返ってくる。このページが全部範囲より古ければ打ち切る
                starts = [((p.get(data_type) or {}).get("interval") or {}).get("startTime") for p in page_points]
                starts = [x for x in starts if x]
                lo_utc = datetime.fromisoformat(lo).astimezone().isoformat()
                # 新しい順なので、範囲より古いものが1件でも出たら、それ以降のページは全部範囲外
                if starts and any(datetime.fromisoformat(x.replace("Z", "+00:00")) < datetime.fromisoformat(lo_utc)
                                  for x in starts):
                    break
                if pages >= 20:
                    break
            if pages >= 500:
                logger.warning(f"{data_type}: 500ページで打ち切った。取りこぼしの可能性あり")
                break
        logger.info(f"{data_type}: {len(out)}件 / {pages}ページ")
        return out

    @staticmethod
    def _civil_date(point: dict, body_key: str, mode: str) -> Optional[str]:
        """そのレコードが属する JST の暦日を返す。

        UTC で切ると日本時間の夜が翌日に流れるため、API が返す civilTime
        （端末のローカル時刻 = JST）を使う。
        """
        body = point.get(body_key) or {}
        if mode == "date":
            d = body.get("date")
        elif mode == "rollup":
            # rollUp の点は UTC の startTime しか持たない。日本時間に直す
            raw = point.get("startTime")
            if not raw:
                return None
            ts = datetime.fromisoformat(raw.replace("Z", "+00:00")) + timedelta(hours=9)
            return ts.strftime("%Y-%m-%d")
        elif mode == "daily_rollup":
            d = ((point.get("civilStartTime") or {}).get("date"))
        elif mode == "sample":
            d = ((body.get("sampleTime") or {}).get("civilTime") or {}).get("date")
        else:
            iv = body.get("interval") or {}
            key = "civilStartTime" if mode == "interval_start" else "civilEndTime"
            d = (iv.get(key) or {}).get("date")
            if not d:
                # sleep は civilEndTime を持たない場合がある。
                # UTC の時刻とオフセットから自力で JST に直す。
                raw = iv.get("endTime" if mode == "interval_end" else "startTime")
                off = iv.get("endUtcOffset" if mode == "interval_end" else "startUtcOffset")
                if not raw:
                    return None
                try:
                    ts = datetime.fromisoformat(raw.replace("Z", "+00:00"))
                    secs = int(str(off).rstrip("s")) if off else 9 * 3600
                    return (ts + timedelta(seconds=secs)).strftime("%Y-%m-%d")
                except (ValueError, TypeError):
                    return None
        if not d:
            return None
        return f"{d['year']:04d}-{d['month']:02d}-{d['day']:02d}"

    def _post(self, path: str, body: dict) -> Any:
        if not self._access_token:
            self._refresh_access_token()

        def go():
            req = urllib.request.Request(
                f"{API_BASE}{path}", data=json.dumps(body).encode(), method="POST",
                headers={"Authorization": f"Bearer {self._access_token}", "Content-Type": "application/json"},
            )
            return _urlopen_with_retry(req, f"POST {path}")

        try:
            return go()
        except RuntimeError as e:
            if " -> 401" not in str(e):
                raise
            self._refresh_access_token()
            return go()

    def _minute_rollup(self, data_type: str, start: date, end: date) -> List[dict]:
        """1分ごとの rollUp。1回の範囲は6時間に区切る（1回あたり最大360点）。"""
        out: List[dict] = []
        t = datetime.fromisoformat(f"{start.isoformat()}T00:00:00{JST}").astimezone()
        stop = datetime.fromisoformat(f"{(end + timedelta(days=1)).isoformat()}T00:00:00{JST}").astimezone()
        utc = lambda x: x.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")  # noqa: E731
        while t < stop:
            nxt = min(t + timedelta(hours=6), stop)
            body: dict = {"range": {"startTime": utc(t), "endTime": utc(nxt)}, "windowSize": "60s"}
            for _ in range(10):
                res = self._post(f"/users/me/dataTypes/{data_type}/dataPoints:rollUp", body) or {}
                out.extend(res.get("rollupDataPoints") or [])
                token = res.get("nextPageToken")
                if not token:
                    break
                body["pageToken"] = token
            t = nxt
        logger.info(f"rollup:{data_type}: {len(out)}件")
        return out

    def _daily_rollup(self, data_type: str, start: date, end: date) -> List[dict]:
        def civil(d: date) -> dict:
            return {"date": {"year": d.year, "month": d.month, "day": d.day},
                    "time": {"hours": 0, "minutes": 0, "seconds": 0, "nanos": 0}}

        body = {"range": {"start": civil(start), "end": civil(end + timedelta(days=1))}, "windowSizeDays": 1}
        res = self._post(f"/users/me/dataTypes/{data_type}/dataPoints:dailyRollUp", body) or {}
        out = res.get("rollupDataPoints") or []
        logger.info(f"daily-rollup:{data_type}: {len(out)}件")
        return out

    def fetch_range(self, start: date, end: date) -> Dict[str, Dict[str, list]]:
        """start〜end（両端含む・JST日付）のデータを日付ごとにまとめて返す。

        日付ごとに個別のクエリを投げるのではなく、期間を一度に引いてから
        JST の暦日で振り分ける。API 呼び出しが日数分の1になる。

        Returns: {"2026-09-09": {"weight": [...], "steps": [...], ...}, ...}
        """
        # JST の [start 00:00, end+1 00:00) を UTC の境界に直す
        lo = f"{start.isoformat()}T00:00:00{JST}"
        hi = f"{(end + timedelta(days=1)).isoformat()}T00:00:00{JST}"
        logger.info(f"取得範囲 (JST): {lo} 〜 {hi}")
        self.errors = {}

        buckets: Dict[str, Dict[str, list]] = {}
        cursor = start
        while cursor <= end:
            buckets[cursor.isoformat()] = {k: [] for k in ALL_KEYS}
            cursor += timedelta(days=1)

        for data_type, member, body_key, mode in DATA_TYPES:
            try:
                points = self._list_all(data_type, member, lo, hi, mode)
            except Exception as e:
                # 1つのデータ型が落ちても他を止めない。ただし黙って
                # 空を保存すると正常なパーティションを潰すので、
                # 呼び出し側が欠けを検知できるよう None を残す。
                logger.error(f"{data_type} の取得に失敗した (Skipping): {e}")
                self.errors[data_type] = "transient" if isinstance(e, TransientError) else "error"
                for day in buckets:
                    buckets[day][data_type] = None
                continue

            dropped = 0
            for p in points:
                day = self._civil_date(p, body_key, mode)
                if day is None:
                    dropped += 1
                    continue
                if day in buckets:
                    buckets[day][data_type].append(p)
            if dropped:
                logger.warning(f"{data_type}: 日付を決められず捨てた {dropped}件")

        # 集計で取るもの。失敗の扱いは list と同じ（None を残して呼び出し側に知らせる）
        jobs = [(f"daily-rollup:{t}", lambda t=t: self._daily_rollup(t, start, end), "daily_rollup")
                for t in DAILY_ROLLUP_TYPES]
        jobs += [(f"rollup:{t}", lambda t=t: self._minute_rollup(t, start, end), "rollup")
                 for t in MINUTE_ROLLUP_TYPES]
        for key, fetch, mode in jobs:
            try:
                points = fetch()
            except Exception as e:
                logger.error(f"{key} の取得に失敗した (Skipping): {e}")
                self.errors[key] = "transient" if isinstance(e, TransientError) else "error"
                for day in buckets:
                    buckets[day][key] = None
                continue
            for p in points:
                day = self._civil_date(p, "", mode)
                if day in buckets:
                    buckets[day][key].append(p)

        return buckets
