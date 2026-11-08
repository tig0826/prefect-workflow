"""Google Health API で、どのデータ型が実際に取れるかを確かめる（2026-11-03）。

レガシー Fitbit Web API が 2026-10-30 に廃止されたので、心拍・HRV・活動などを
Google Health に移す。公式の一覧はあるが、filter に使える項目名や応答のキー名は
データ型ごとに違い、文書に無いものもあるので、実データで確かめてから取り込みを書く。

使い方（Mac から）:
    .venv/bin/python -m google_health_exporter.probe_data_types > /tmp/gh_probe.txt

トークンは表示しない。応答は1件目だけを短く表示する。
"""

import json
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

from google_health_exporter.google_health_flow import get_credentials
from google_health_exporter.google_health_scraper import API_BASE, GoogleHealthScraper

# (パス, filter に使う名前)
TYPES = [
    ("heart-rate", "heart_rate"),
    ("heart-rate-variability", "heart_rate_variability"),
    ("daily-heart-rate-variability", "daily_heart_rate_variability"),
    ("daily-resting-heart-rate", "daily_resting_heart_rate"),
    ("daily-heart-rate-zones", "daily_heart_rate_zones"),
    ("oxygen-saturation", "oxygen_saturation"),
    ("daily-oxygen-saturation", "daily_oxygen_saturation"),
    ("daily-respiratory-rate", "daily_respiratory_rate"),
    ("respiratory-rate-sleep-summary", "respiratory_rate_sleep_summary"),
    ("daily-sleep-temperature-derivations", "daily_sleep_temperature_derivations"),
    ("distance", "distance"),
    ("active-energy-burned", "active_energy_burned"),
    ("active-minutes", "active_minutes"),
    ("active-zone-minutes", "active_zone_minutes"),
    ("activity-level", "activity_level"),
    ("sedentary-period", "sedentary_period"),
    ("time-in-heart-rate-zone", "time_in_heart_rate_zone"),
    ("altitude", "altitude"),
    ("exercise", "exercise"),
    ("vo2-max", "vo2_max"),
    ("daily-vo2-max", "daily_vo2_max"),
]

FILTER_MEMBERS = [
    "sample_time.physical_time",
    "interval.start_time",
    "interval.end_time",
    "date",
]

# rollUp でしか取れない／rollUp の方が軽いもの
ROLLUP_TYPES = ["heart-rate", "total-calories", "floors", "steps", "active-minutes", "active-zone-minutes"]


def short(obj, n=700):
    s = json.dumps(obj, ensure_ascii=False)
    return s if len(s) <= n else s[:n] + " …"


def main():
    cid, cs, token = get_credentials.fn()
    sc = GoogleHealthScraper(cid, cs, token)
    now = datetime.now(timezone(timedelta(hours=9)))
    lo = (now - timedelta(days=3)).strftime("%Y-%m-%dT00:00:00+09:00")
    hi = (now + timedelta(days=1)).strftime("%Y-%m-%dT00:00:00+09:00")
    lo_date, hi_date = lo[:10], hi[:10]

    for path, param in TYPES:
        print(f"\n=== {path}")
        ok = False
        for m in FILTER_MEMBERS:
            a, b = (lo_date, hi_date) if m == "date" else (lo, hi)
            expr = f'{param}.{m} >= "{a}" AND {param}.{m} < "{b}"'
            try:
                res = sc._get(f"/users/me/dataTypes/{path}/dataPoints", {"filter": expr, "pageSize": 3})
            except Exception as e:  # noqa: BLE001
                msg = str(e).split("\n", 1)[-1][:160].replace("\n", " ")
                print(f"  filter {m}: NG {msg}")
                continue
            pts = (res or {}).get("dataPoints") or []
            print(f"  filter {m}: OK {len(pts)}件{'（次ページあり）' if (res or {}).get('nextPageToken') else ''}")
            if pts:
                print(f"  例: {short(pts[0])}")
            ok = True
            break
        if not ok:
            try:
                res = sc._get(f"/users/me/dataTypes/{path}/dataPoints", {"pageSize": 2})
                pts = (res or {}).get("dataPoints") or []
                print(f"  filter なし: OK {len(pts)}件")
                if pts:
                    print(f"  例: {short(pts[0])}")
            except Exception as e:  # noqa: BLE001
                print(f"  filter なし: NG {str(e).split(chr(10), 1)[-1][:200]}")

    # rollUp（1時間を60秒刻み）
    end = now.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
    start = end - timedelta(hours=1)
    for path in ROLLUP_TYPES:
        print(f"\n=== rollUp {path}")
        body = {"range": {"startTime": start.strftime("%Y-%m-%dT%H:%M:%SZ"),
                          "endTime": end.strftime("%Y-%m-%dT%H:%M:%SZ")},
                "windowSize": "60s"}
        try:
            if not sc._access_token:
                sc._refresh_access_token()
            req = urllib.request.Request(
                f"{API_BASE}/users/me/dataTypes/{path}/dataPoints:rollUp",
                data=json.dumps(body).encode(), method="POST",
                headers={"Authorization": f"Bearer {sc._access_token}", "Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=60) as r:
                res = json.loads(r.read() or b"{}")
            pts = res.get("rollupDataPoints") or []
            print(f"  OK {len(pts)}件  例: {short(pts[0]) if pts else '-'}")
        except urllib.error.HTTPError as e:
            print(f"  NG {e.code} {e.read().decode(errors='replace')[:200]}")
        except Exception as e:  # noqa: BLE001
            print(f"  NG {str(e)[:200]}")


if __name__ == "__main__":
    main()
