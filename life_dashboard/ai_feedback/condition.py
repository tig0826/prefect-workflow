"""コンディションの見守り（2026-10-14 追加）。

気分の落ち込みや心身の不調は、本人が自覚するより先に生活のデータに出ることが多い
（睡眠の乱れ → 疲れやすさ → 受け身の娯楽への置き換わり → 活動・食事・人付き合いの変化、の順が典型）。
ここでは「その人の普段」からのずれを毎日判定し、いくつかのずれが数日続いたときに段階を上げる。

★設計の決まり★
  ・一般的な基準値ではなく「その人の普段」と比べる（直近 8〜35 日前の中央値とばらつき）
  ・1日だけのずれでは反応しない（直近5日のうち3日以上ずれている信号だけを数える）
  ・夜や朝の重い食事・デリバリーは、普段との比較ではなく「起きたこと」自体を強めの信号として数える
    （夜間の過食は、疲労・ストレス・概日リズムの乱れと結びつきやすい行動として知られている）
  ・記録が無いことは「良い」とも「悪い」とも読まない。ただし普段つけている記録が途切れることは信号にする
  ・診断はしない。段階は「声のかけ方を変える目安」にだけ使う
  ・個人に固有の情報はコードに書かない。人に頼ることは一般的な言い方（医療機関・相談窓口など）で勧める

段階: 0 = 普段どおり / 1 = 注意（スコア2以上）/ 2 = 警戒（スコア4以上、または注意が2週間続く）
結果は life_gold.condition_daily に保存し、日次FB・チャット・ダッシュボードが参照する。
"""

from __future__ import annotations

import datetime
import json
import statistics
from dataclasses import dataclass
from zoneinfo import ZoneInfo

from prefect import flow, task

from ai_feedback import issue_tracker as it
from common.jp_holidays import is_workday
from common.retry_policy import STORAGE_RETRY
from common.trino_api import TrinoAPI

JST = ZoneInfo("Asia/Tokyo")
TRINO = TrinoAPI(host="trino.mynet", port=80, user="tig", catalog="iceberg")

TABLE = "iceberg.life_gold.condition_daily"

LEVEL_LABELS = {0: "普段どおり", 1: "注意", 2: "警戒"}

# ── 判定の調整値 ──
BASELINE_FROM = 35       # 普段 = 判定日の 35〜8 日前
BASELINE_TO = 8
MIN_BASELINE_DAYS = 10   # これより記録が少ない信号は判定しない
K = 1.5                  # 中央値から「ばらつき × K」以上離れたらずれとみなす
RECENT_DAYS = 5          # 直近5日のうち
SUSTAIN_DAYS = 3         # 3日以上ずれていたら「続いている」
EVENT_WINDOW = 7         # 食事のできごとは直近7日で数える

# ── 崩れの予兆（2026-11-12）──
# 「その信号が出ていたあと、業務・勉強・開発の時間が普段より落ちた（active_down が始まった）ことが
#  どれくらい多かったか」を過去のデータで確かめ、当たっていた信号だけを「予兆」として扱う。
# 結果は Prefect Variable に置き、PRECURSOR_REFRESH_DAYS ごとに自動で計算し直す（データが増えるほど確かになる）。
PRECURSOR_VAR = "condition_precursors"
PRECURSOR_HORIZON = 14          # 信号が出てから何日以内の崩れを「当たり」とするか
PRECURSOR_HISTORY_DAYS = 400    # 何日さかのぼって確かめるか
PRECURSOR_REFRESH_DAYS = 30
PRECURSOR_MIN_LIFT = 1.4        # 信号が出ていた後の崩れやすさが、ふだんの何倍以上なら予兆とみなすか
PRECURSOR_MIN_PRECEDED = 0.5    # 過去の崩れの何割以上の前に出ていたか
PRECURSOR_MIN_ONSETS = 3        # 崩れがこれより少ないうちは判定しない
OUTCOME_KEY = "active_down"
# 記録そのものが取れなかった期間（端末の故障など）。ここで始まった「崩れ」は数えない。
# Prefect Variable condition_backtest_exclude（[["YYYY-MM-DD","YYYY-MM-DD"], ...]）で足せる
DEFAULT_BACKTEST_EXCLUDE = [["2026-11-06", "2026-11-10"]]

ESCALATE_DAYS = 14       # 「注意」が2週間続いたら「警戒」（うつ病の診断基準が「2週間以上の持続」を目安にしているのにならう）

# 重い食事 = その人の普段の上位10%（90パーセンタイル）を超え、かつ下の下限も超える食事区分
# 一律の kcal だと、普段から夕食が多い人では毎日のように引っかかってしまうため
HEAVY_PERCENTILE = 0.9
HEAVY_FLOOR_KCAL = {"dinner_kcal": 1200, "snack_kcal": 600, "breakfast_kcal": 800}
MEAL_LABELS = {"dinner_kcal": "夕食", "snack_kcal": "間食", "breakfast_kcal": "朝食"}
# デリバリーアプリ（スマホの前面アプリ名）。一般的なものを既定にし、Prefect Variable で上書きできる
DEFAULT_DELIVERY_APPS = ["Uber Eats", "出前館", "Wolt", "menu", "Demae-can", "foodpanda", "DoorDash"]
DELIVERY_MIN_SEC = 120   # 2分以上アプリを開いていたら「使った」とみなす


@dataclass(frozen=True)
class Signal:
    key: str
    label: str
    field: str
    direction: str        # "high" | "low" | "both"
    min_delta: float      # ばらつきが小さすぎる指標でも、これ未満の差はずれとみなさない
    unit: str
    workday_only: bool = False


SIGNALS: list[Signal] = [
    Signal("sleep_short", "睡眠が短い", "sleep_h", "low", 0.75, "時間"),
    Signal("sleep_long", "寝すぎている・起きられない", "sleep_h", "high", 1.5, "時間"),
    Signal("bedtime_late", "寝る時刻が遅い", "bed_h", "high", 1.0, "時"),
    # 直近7日の寝る時刻のばらつき（標準偏差）。2026-11-12 追加。週単位で見ると業務時間と最も強く
    # 結びついていた（r=-0.50）。遅い・早いより「日によって違う」ことの方が崩れの前に出ていた
    Signal("bed_irregular", "寝る時刻が日によってばらつく", "bed_sd7", "high", 0.5, "時間"),
    Signal("rhr_high", "安静時心拍が高い", "rhr", "high", 3, "bpm"),
    Signal("hrv_low", "心拍変動（HRV）が低い", "hrv", "low", 5, "ms"),
    Signal("steps_low", "歩数が少ない", "steps", "low", 1500, "歩"),
    Signal("sedentary_high", "座っている時間が長い", "sedentary_h", "high", 1.0, "時間"),
    Signal("late_unlocks", "深夜（0〜4時）にスマホを開く", "late_unlocks", "high", 2, "回"),
    Signal("rapid_unlocks", "短い間隔で何度もスマホを開く", "rapid_unlocks", "high", 5, "回"),
    Signal("passive_up", "受け身の娯楽・閲覧が多い", "passive_h", "high", 1.0, "時間"),
    Signal("active_down", "業務・勉強・開発が少ない", "active_h", "low", 1.0, "時間", workday_only=True),
    Signal("kcal_change", "食事量がいつもと違う", "kcal", "both", 500, "kcal"),
]


def _iso(d: datetime.date) -> str:
    return d.isoformat()


def _delivery_apps() -> list[str]:
    try:
        from prefect.variables import Variable

        v = Variable.get("care_delivery_apps", default=None)
        if v:
            return [s.strip() for s in (v if isinstance(v, list) else str(v).split(",")) if s.strip()]
    except Exception:  # noqa: BLE001
        pass
    return DEFAULT_DELIVERY_APPS


# ─────────────────────────────────────────────────────────────
# 取得
# ─────────────────────────────────────────────────────────────

def fetch_days(start: str, end: str) -> list[dict]:
    apps = ", ".join("'" + a.replace("'", "''") + "'" for a in _delivery_apps())
    rows = it._records(TRINO.execute_query(f"""
        WITH days AS (
            SELECT d FROM UNNEST(sequence(DATE '{start}', DATE '{end}', INTERVAL '1' DAY)) AS t(d)
        ),
        sl AS (
            SELECT CAST(end_time_jst AS DATE) AS d,
                   CAST(max_by(start_time_jst, duration_sec) AS VARCHAR) AS bed_ts
            FROM iceberg.life_silver.fitbit_sleep
            WHERE is_main_sleep AND CAST(end_time_jst AS DATE) BETWEEN DATE '{start}' AND DATE '{end}'
            GROUP BY 1
        ),
        rec AS (
            SELECT target_date AS d, max(hrv_daily_rmssd) AS hrv
            FROM iceberg.life_silver.fitbit_recovery
            WHERE signals_available >= 3 AND target_date BETWEEN DATE '{start}' AND DATE '{end}'
            GROUP BY 1
        ),
        slots AS (
            SELECT slot_date_jst AS d, sum(overlap_sec) AS total_sec,
                   sum(CASE WHEN cat_main IN ('MEDIA','GAME','MANGA','SOCIAL','BROWSING') THEN overlap_sec ELSE 0 END) AS passive_sec
            FROM iceberg.life_gold.mrt_behavior_slots_15m
            WHERE slot_date_jst BETWEEN DATE '{start}' AND DATE '{end}'
            GROUP BY 1
        ),
        meals AS (
            SELECT meal_date AS d, count(*) AS n_items, sum(calories_kcal) AS kcal,
                   sum(CASE WHEN meal_type = '夕食' THEN calories_kcal ELSE 0 END) AS dinner_kcal,
                   sum(CASE WHEN meal_type = '間食' THEN calories_kcal ELSE 0 END) AS snack_kcal,
                   sum(CASE WHEN meal_type = '朝食' THEN calories_kcal ELSE 0 END) AS breakfast_kcal
            FROM iceberg.life_silver.asken_meal
            WHERE meal_date BETWEEN DATE '{start}' AND DATE '{end}'
            GROUP BY 1
        ),
        deliv AS (
            SELECT CAST(event_start_time_jst AS DATE) AS d,
                   sum(CASE WHEN hour(event_start_time_jst) >= 21 OR hour(event_start_time_jst) < 5
                            THEN duration_sec ELSE 0 END) AS night_sec,
                   sum(CASE WHEN hour(event_start_time_jst) BETWEEN 5 AND 9 THEN duration_sec ELSE 0 END) AS morning_sec
            FROM iceberg.life_silver.aw_window_events
            WHERE raw_app_name IN ({apps})
              AND CAST(event_start_time_jst AS DATE) BETWEEN DATE '{start}' AND DATE '{end}'
            GROUP BY 1
        )
        SELECT CAST(days.d AS VARCHAR) AS d,
               f.total_minutes_asleep AS sleep_min, sl.bed_ts, f.resting_heart_rate AS rhr, rec.hrv,
               f.steps, f.sedentary_minutes,
               p.unlock_count_00_04 AS late_unlocks, p.rapid_reunlock_count AS rapid_unlocks,
               slots.total_sec, slots.passive_sec,
               w.work_core_sec, w.study_core_sec, w.dev_core_sec,
               meals.n_items, meals.kcal, meals.dinner_kcal, meals.snack_kcal, meals.breakfast_kcal,
               deliv.night_sec AS deliv_night_sec, deliv.morning_sec AS deliv_morning_sec
        FROM days
        LEFT JOIN iceberg.life_gold.mrt_fitness_daily_summary f ON f.target_date = days.d
        LEFT JOIN sl ON sl.d = days.d
        LEFT JOIN rec ON rec.d = days.d
        LEFT JOIN iceberg.life_gold.mrt_ai_phone_daily p ON p.target_date = days.d
        LEFT JOIN slots ON slots.d = days.d
        LEFT JOIN iceberg.life_gold.mrt_aw_daily_work_summary w ON w.target_date = days.d
        LEFT JOIN meals ON meals.d = days.d
        LEFT JOIN deliv ON deliv.d = days.d
        ORDER BY 1
    """))
    return [normalize_day(r) for r in rows]


def _num(v):
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if f != f else f  # NaN → None


def normalize_day(r: dict) -> dict:
    """1日分の生の値を、判定に使う単位にそろえる。記録が無いものは None のまま。"""
    sleep_min = _num(r.get("sleep_min"))
    bed_h = None
    if r.get("bed_ts"):
        try:
            t = datetime.datetime.fromisoformat(str(r["bed_ts"])[:19])
            h = t.hour + t.minute / 60
            if h < 12:
                bed_h = h + 24       # 0時〜12時の就寝は「24時以降」として扱う
            elif h >= 18:
                bed_h = h
            # 12〜18時に始まる主睡眠は昼寝や記録の誤判定が多いので就寝時刻としては使わない
        except ValueError:
            pass
    total_sec = _num(r.get("total_sec"))
    has_slots = total_sec is not None and total_sec > 0
    active = None
    if has_slots:
        active = sum(_num(r.get(k)) or 0 for k in ("work_core_sec", "study_core_sec", "dev_core_sec")) / 3600
    steps = _num(r.get("steps"))
    sed = _num(r.get("sedentary_minutes"))
    n_items = _num(r.get("n_items"))
    return {
        "date": str(r["d"]),
        "sleep_h": sleep_min / 60 if sleep_min and sleep_min > 60 else None,
        "bed_h": bed_h,
        "rhr": _num(r.get("rhr")) or None,
        "hrv": _num(r.get("hrv")),
        "steps": steps if steps and steps > 0 else None,
        "sedentary_h": sed / 60 if sed and sed > 0 else None,
        "late_unlocks": _num(r.get("late_unlocks")),
        "rapid_unlocks": _num(r.get("rapid_unlocks")),
        "passive_h": (_num(r.get("passive_sec")) or 0) / 3600 if has_slots else None,
        "active_h": active,
        "kcal": _num(r.get("kcal")) if n_items else None,
        "meal_logged": bool(n_items),
        "dinner_kcal": _num(r.get("dinner_kcal")) or 0,
        "snack_kcal": _num(r.get("snack_kcal")) or 0,
        "breakfast_kcal": _num(r.get("breakfast_kcal")) or 0,
        "deliv_night_sec": _num(r.get("deliv_night_sec")) or 0,
        "deliv_morning_sec": _num(r.get("deliv_morning_sec")) or 0,
    }


# ─────────────────────────────────────────────────────────────
# 判定（純粋な関数。テストしやすいように取得と分けている）
# ─────────────────────────────────────────────────────────────

def _quantile(values: list[float], p: float) -> float | None:
    s = sorted(values)
    if not s:
        return None
    i = (len(s) - 1) * p
    lo, hi = int(i), min(int(i) + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (i - lo)


def _robust(values: list[float]) -> tuple[float, float]:
    med = statistics.median(values)
    mad = statistics.median([abs(v - med) for v in values]) * 1.4826
    return med, mad


def _deviates(v: float, med: float, spread: float, sig: Signal) -> bool:
    th = max(K * spread, sig.min_delta)
    if sig.direction == "high":
        return v > med + th
    if sig.direction == "low":
        return v < med - th
    return abs(v - med) > th


def add_rolling(days: list[dict]) -> list[dict]:
    """日をまたいで計算する値を足す（古い順の days をそのまま書き換える）。

    bed_sd7: 直近7日（当日を含む）の寝る時刻の標準偏差。4日以上の記録が無ければ None。
    """
    beds = [d.get("bed_h") for d in days]
    for i, d in enumerate(days):
        if "bed_sd7" in d:
            continue
        w = [b for b in beds[max(0, i - 6): i + 1] if b is not None]
        d["bed_sd7"] = statistics.stdev(w) if len(w) >= 4 else None
    return days


def signal_state(by_date: dict, t: datetime.date, sig: Signal) -> dict | None:
    """t の時点で、その信号が「普段から離れた状態が続いている」か。判定できなければ None。"""
    def ok(ds: str) -> bool:
        return (not sig.workday_only) or is_workday(ds)

    base_dates = [_iso(t - datetime.timedelta(days=i)) for i in range(BASELINE_FROM, BASELINE_TO - 1, -1)]
    recent_dates = [_iso(t - datetime.timedelta(days=i)) for i in range(RECENT_DAYS - 1, -1, -1)]
    base = [by_date[ds].get(sig.field) for ds in base_dates
            if ds in by_date and by_date[ds].get(sig.field) is not None and ok(ds)]
    if len(base) < MIN_BASELINE_DAYS:
        return None
    med, spread = _robust(base)
    evaluable, hits = 0, []
    for ds in recent_dates:
        row = by_date.get(ds)
        if not row or row.get(sig.field) is None or not ok(ds):
            continue
        evaluable += 1
        if _deviates(row[sig.field], med, spread, sig):
            hits.append(ds)
    if evaluable < SUSTAIN_DAYS:
        return None
    return {"on": len(hits) >= SUSTAIN_DAYS, "hits": hits, "evaluable": evaluable, "median": med}


def evaluate(days: list[dict], target: str, prev_scores: list[int] | None = None,
             precursors: dict | None = None) -> dict:
    """days は target を含む過去 BASELINE_FROM 日以上の日ごとの値（古い順）。

    prev_scores は target より前の日のスコア（古い順）。「注意」が続いているかの判定に使う。
    （段階ではなくスコアで見るのは、一度「警戒」になると自分自身を根拠に下がらなくなるのを防ぐため）
    precursors は load_precursors() の結果。当たっていた信号に「予兆」の印を付ける（スコアは変えない）。
    """
    add_rolling(days)
    by_date = {d["date"]: d for d in days}
    t = datetime.date.fromisoformat(target)
    base_dates = [_iso(t - datetime.timedelta(days=i)) for i in range(BASELINE_FROM, BASELINE_TO - 1, -1)]
    recent_dates = [_iso(t - datetime.timedelta(days=i)) for i in range(RECENT_DAYS - 1, -1, -1)]
    event_dates = [_iso(t - datetime.timedelta(days=i)) for i in range(EVENT_WINDOW - 1, -1, -1)]

    sustained: list[dict] = []
    for sig in SIGNALS:
        st = signal_state(by_date, t, sig)
        if not st or not st["on"]:
            continue
        latest = by_date[st["hits"][-1]][sig.field]
        item = {
            "key": sig.key, "label": sig.label, "unit": sig.unit,
            "days": len(st["hits"]), "of": st["evaluable"],
            "recent": round(latest, 1), "usual": round(st["median"], 1),
        }
        pre = (precursors or {}).get("signals", {}).get(sig.key)
        if pre and pre.get("is_precursor"):
            item["precursor"] = {k: pre[k] for k in ("preceded", "of", "lead_days", "lift")}
        sustained.append(item)

    # 普段つけている食事の記録が途切れている（調子が悪いときほど記録しなくなる）
    base_logged = [by_date[ds]["meal_logged"] for ds in base_dates if ds in by_date]
    if len(base_logged) >= MIN_BASELINE_DAYS and sum(base_logged) / len(base_logged) >= 0.7:
        missing = [ds for ds in recent_dates if ds in by_date and not by_date[ds]["meal_logged"]]
        if len(missing) >= SUSTAIN_DAYS:
            sustained.append({"key": "meal_log_gap", "label": "いつもつけている食事の記録が途切れている",
                              "unit": "日", "days": len(missing), "of": len(recent_dates),
                              "recent": None, "usual": None})

    # できごと（普段との比較ではなく、起きたこと自体を数える）
    #  ・夜（21〜5時）や朝（5〜10時）のデリバリー注文: 自炊や外出の気力が落ちたとき、
    #    夜更かしで空腹になったときに増えやすい。1回でも数える
    #  ・その人にとって多すぎる食事: ストレス時の過食・夜間の過食は気分の落ち込みや睡眠不足と結びつきやすい
    #  ・4時間未満の睡眠
    logged_base = [by_date[ds] for ds in base_dates if ds in by_date and by_date[ds]["meal_logged"]]
    heavy_th = {}
    for k, floor in HEAVY_FLOOR_KCAL.items():
        p = _quantile([r[k] for r in logged_base], HEAVY_PERCENTILE) if len(logged_base) >= MIN_BASELINE_DAYS else None
        heavy_th[k] = max(floor, p or floor)

    events: list[dict] = []
    for ds in event_dates:
        row = by_date.get(ds)
        if not row:
            continue
        if row["deliv_night_sec"] >= DELIVERY_MIN_SEC:
            events.append({"date": ds, "kind": "delivery_night", "detail": "夜〜深夜にデリバリーアプリを使用"})
        if row["deliv_morning_sec"] >= DELIVERY_MIN_SEC:
            events.append({"date": ds, "kind": "delivery_morning", "detail": "朝にデリバリーアプリを使用"})
        heavy = [f"{MEAL_LABELS[k]} {row[k]:.0f}kcal" for k in HEAVY_FLOOR_KCAL if row[k] > heavy_th[k]]
        if heavy:
            events.append({"date": ds, "kind": "heavy_meal", "detail": "いつもより多い食事（" + "・".join(heavy) + "）"})
        if row["sleep_h"] is not None and row["sleep_h"] < 4:
            events.append({"date": ds, "kind": "very_short_sleep", "detail": f"睡眠 {row['sleep_h']:.1f}時間"})

    def _days(kinds: tuple[str, ...]) -> int:
        return len({e["date"] for e in events if e["kind"] in kinds})

    delivery_days = _days(("delivery_night", "delivery_morning"))
    heavy_days = _days(("heavy_meal",))
    short_sleep_days = _days(("very_short_sleep",))

    score = len(sustained)
    score += 1 if delivery_days >= 1 else 0      # 夜・朝のデリバリーは1回でも数える
    score += 1 if delivery_days >= 3 else 0      # 週の半分近くなら習慣化しつつある
    score += 1 if heavy_days >= 2 else 0
    score += 1 if short_sleep_days >= 2 else 0

    level = 2 if score >= 4 else 1 if score >= 2 else 0
    reason = None
    # 一つひとつは小さくても、2週間続いていること自体を重く見る
    need = ESCALATE_DAYS - 1
    if level == 1 and prev_scores and len(prev_scores) >= need and all(sc >= 2 for sc in prev_scores[-need:]):
        level, reason = 2, "注意の状態が2週間続いている"

    return {
        "date": target,
        "level": level,
        "level_label": LEVEL_LABELS[level],
        "score": score,
        "precursors": [s["label"] for s in sustained if s.get("precursor")],
        "signals": sustained,
        "events": events,
        "escalation_reason": reason,
    }


# ─────────────────────────────────────────────────────────────
# 予兆の当たり外れを過去のデータで確かめる（2026-11-12）
# ─────────────────────────────────────────────────────────────

def backtest(days: list[dict], horizon: int = PRECURSOR_HORIZON,
             exclude: list[list[str]] | None = None) -> dict:
    """各信号が、過去の「崩れ」（OUTCOME_KEY が新たに始まった日）の前にどれだけ出ていたかを数える。

    返す signals[key]:
      fired_days … 信号が出ていた日数（崩れの最中の日は除く）
      precision  … 信号が出ていた日のうち、horizon 日以内に崩れが始まった割合
      base_rate  … どの日でもよいときに、horizon 日以内に崩れが始まる割合
      lift       … precision / base_rate（1 より大きいほど「出ていると崩れやすい」）
      preceded / of … 崩れ of 回のうち、直前 horizon 日に信号が出ていた回数
      lead_days  … 出始めから崩れまでの平均日数
    """
    add_rolling(days)
    by_date = {d["date"]: d for d in days}
    dates = [d["date"] for d in days]
    excl = [(a, b) for a, b in (exclude or [])]
    sig_by_key = {s.key: s for s in SIGNALS}
    state: dict[str, list] = {}
    for key, sig in sig_by_key.items():
        col = []
        for ds in dates:
            st = signal_state(by_date, datetime.date.fromisoformat(ds), sig)
            col.append(None if st is None else st["on"])
        state[key] = col
    out_col = state[OUTCOME_KEY]
    onsets = [i for i in range(1, len(dates))
              if out_col[i] is True and out_col[i - 1] is False
              and not any(a <= dates[i] <= b for a, b in excl)]
    n_days = len(dates)
    result = {"computed": dates[-1] if dates else None, "horizon": horizon,
              "onsets": [dates[i] for i in onsets], "signals": {}}
    for key, col in state.items():
        if key == OUTCOME_KEY:
            continue
        n_all = hit_all = n_f = hit_f = 0
        for i in range(n_days - horizon):
            if out_col[i] is not False:
                continue
            nxt = any(i < o <= i + horizon for o in onsets)
            n_all += 1
            hit_all += nxt
            if col[i] is True:
                n_f += 1
                hit_f += nxt
        leads = []
        for o in onsets:
            for i in range(max(0, o - horizon), o):
                if col[i] is True:
                    leads.append(o - i)
                    break
        precision = hit_f / n_f if n_f else 0.0
        base = hit_all / n_all if n_all else 0.0
        lift = precision / base if base else 0.0
        preceded, of = len(leads), len(onsets)
        result["signals"][key] = {
            "label": sig_by_key[key].label,
            "fired_days": n_f, "precision": round(precision, 2), "base_rate": round(base, 2),
            "lift": round(lift, 2), "preceded": preceded, "of": of,
            "lead_days": round(sum(leads) / len(leads), 1) if leads else None,
            "is_precursor": (of >= PRECURSOR_MIN_ONSETS and lift >= PRECURSOR_MIN_LIFT
                             and preceded / of >= PRECURSOR_MIN_PRECEDED),
        }
    return result


def _backtest_exclude() -> list[list[str]]:
    try:
        from prefect.variables import Variable

        v = Variable.get("condition_backtest_exclude", default=None)
        if isinstance(v, list):
            return [list(x) for x in v]
    except Exception:  # noqa: BLE001
        pass
    return DEFAULT_BACKTEST_EXCLUDE


def load_precursors(target: str, force: bool = False) -> dict:
    """保存してある当たり外れを返す。無い・古いときは計算し直して保存する。失敗したら空。"""
    from prefect.variables import Variable

    cached = None
    try:
        cached = Variable.get(PRECURSOR_VAR, default=None)
    except Exception:  # noqa: BLE001
        pass
    fresh = (
        isinstance(cached, dict) and cached.get("computed")
        and (datetime.date.fromisoformat(target) - datetime.date.fromisoformat(cached["computed"])).days
        < PRECURSOR_REFRESH_DAYS
    )
    if fresh and not force:
        return cached
    try:
        t = datetime.date.fromisoformat(target)
        days = fetch_days(_iso(t - datetime.timedelta(days=PRECURSOR_HISTORY_DAYS)), target)
        res = backtest(days, exclude=_backtest_exclude())
        Variable.set(PRECURSOR_VAR, res, overwrite=True)
        print_precursors(res)
        return res
    except Exception as e:  # noqa: BLE001
        print(f"⚠️ 予兆の当たり外れを計算できなかった（予兆の印なしで続行）: {e}")
        return cached if isinstance(cached, dict) else {}


def print_precursors(res: dict) -> None:
    print(f"🔎 予兆の当たり外れ（{res.get('computed')} 時点、崩れ {len(res.get('onsets') or [])} 回: "
          f"{', '.join(res.get('onsets') or [])}）")
    rows = sorted((res.get("signals") or {}).values(), key=lambda r: -r["lift"])
    for r in rows:
        if not r["fired_days"]:
            continue
        mark = "◎予兆" if r["is_precursor"] else "  "
        print(f"   {mark} {r['label']}: 出た{r['fired_days']}日 / 崩れやすさ {r['lift']}倍 / "
              f"崩れ{r['of']}回のうち{r['preceded']}回の前に出ていた（平均{r['lead_days']}日前）")


# ─────────────────────────────────────────────────────────────
# 保存・参照
# ─────────────────────────────────────────────────────────────

def _ensure_table():
    TRINO.execute_action(f"""
        CREATE TABLE IF NOT EXISTS {TABLE} (
            target_date DATE,
            level INTEGER,
            score INTEGER,
            signals VARCHAR,
            events VARCHAR,
            escalation_reason VARCHAR,
            computed_at TIMESTAMP(6)
        )
    """)


def _prev_scores(target: str, n: int = ESCALATE_DAYS) -> list[int]:
    try:
        rows = it._records(TRINO.execute_query(f"""
            SELECT score FROM {TABLE}
            WHERE target_date < DATE '{target}' AND target_date >= DATE '{target}' - INTERVAL '{n}' DAY
            ORDER BY target_date
        """))
        return [int(r["score"]) for r in rows]
    except Exception:  # noqa: BLE001
        return []


def _save(results: list[dict]) -> None:
    if not results:
        return
    import pandas as pd

    dates = ", ".join(f"DATE '{r['date']}'" for r in results)
    TRINO.execute_action(f"DELETE FROM {TABLE} WHERE target_date IN ({dates})")
    now = datetime.datetime.now(JST).replace(tzinfo=None)
    TRINO.insert_table("condition_daily", "life_gold", pd.DataFrame([{
        "target_date": datetime.date.fromisoformat(r["date"]),
        "level": r["level"],
        "score": r["score"],
        "signals": json.dumps(r["signals"], ensure_ascii=False),
        "events": json.dumps(r["events"], ensure_ascii=False),
        "escalation_reason": r["escalation_reason"],
        "computed_at": now,
    } for r in results]))


@task(name="Evaluate condition", **STORAGE_RETRY)
def evaluate_and_save(target: str, backfill_days: int = 0) -> dict:
    """target（と、backfill_days > 0 なら遡った日々）を判定して保存する。

    データは1回だけまとめて取り、古い日から順に判定する（前日までのスコアを「注意の継続」に使うため）。
    """
    t = datetime.date.fromisoformat(target)
    first = t - datetime.timedelta(days=backfill_days)
    _ensure_table()
    days = fetch_days(_iso(first - datetime.timedelta(days=BASELINE_FROM)), target)
    scores = _prev_scores(_iso(first))
    precursors = load_precursors(target)
    results = []
    for i in range(backfill_days, -1, -1):
        ds = _iso(t - datetime.timedelta(days=i))
        r = evaluate(days, ds, scores, precursors)
        scores.append(r["score"])
        results.append(r)
    _save(results)
    result = results[-1]
    print(f"🩺 コンディション {target}: {result['level_label']}（score {result['score']}）"
          f" 信号 {[s['key'] for s in result['signals']]} 予兆 {result['precursors']} できごと {len(result['events'])}件")
    if backfill_days:
        dist = {lbl: sum(1 for r in results if r["level"] == lv) for lv, lbl in LEVEL_LABELS.items()}
        print(f"   {len(results)}日分を作り直した: {dist}")
    return result


def previous_level(target: str) -> int | None:
    try:
        rows = it._records(TRINO.execute_query(f"""
            SELECT level FROM {TABLE} WHERE target_date < DATE '{target}'
            ORDER BY target_date DESC LIMIT 1
        """))
        return int(rows[0]["level"]) if rows else None
    except Exception:  # noqa: BLE001
        return None


# ─────────────────────────────────────────────────────────────
# 段階が「警戒」に上がったときだけメールで一言
# ─────────────────────────────────────────────────────────────

def render_alert_html(result: dict, link: str) -> str:
    import html

    e = html.escape
    items = "".join(f"<li>{e(s['label'])}（直近{s['of']}日のうち{s['days']}日）</li>" for s in result["signals"])
    ev = "".join(f"<li>{e(x['date'][5:])} {e(x['detail'])}</li>" for x in result["events"][:6])
    return (
        '<!doctype html><html><body style="margin:0;background:#fff">'
        '<div style="max-width:600px;margin:0 auto;padding:16px;font-family:-apple-system,\'Hiragino Sans\','
        '\'Noto Sans JP\',sans-serif;color:#0b0b0b;font-size:14px;line-height:1.7">'
        '<p>ここ数日、いつもの生活リズムから離れている様子がいくつか続いています。'
        '責めるためのお知らせではありません。疲れがたまっているサインかもしれないので、'
        '今日は少しだけ自分をいたわる日にしてみてください。</p>'
        + (f'<p style="font-weight:bold;margin-bottom:4px">続いている変化</p><ul>{items}</ul>' if items else '')
        + (f'<p style="font-weight:bold;margin-bottom:4px">最近のできごと</p><ul>{ev}</ul>' if ev else '')
        + '<p>こういう状態が2週間ほど続くときや、眠れない・食べられない・何をしても楽しくない状態が続くときは、'
          '一人で抱えずに身近な人や、かかりつけ医・心療内科などの医療機関、自治体の相談窓口に相談してみてください。</p>'
        + f'<p><a href="{e(link)}" style="color:#2a78d6">ダッシュボードを開く</a></p>'
        '<p style="font-size:11px;color:#898781">生活のデータから自動で判定したものです。診断ではありません。</p>'
        '</div></body></html>'
    )


@task(name="Send condition alert", retries=1, retry_delay_seconds=60)
def maybe_alert(result: dict, prev: int | None) -> bool:
    """「警戒」に上がった日だけ送る（毎日は送らない。上がり続けている間は黙る）。"""
    if result["level"] < 2 or (prev is not None and prev >= 2):
        return False
    import smtplib
    from email.mime.multipart import MIMEMultipart
    from email.mime.text import MIMEText

    from prefect.blocks.system import Secret
    from prefect.variables import Variable

    address = Variable.get("report_mail_address", default=None)
    if not address:
        print("⚠️ report_mail_address が未設定なので見守りのメールは送らない")
        return False
    password = "".join(Secret.load("gmail-app-password").get().split())
    to_addr = Variable.get("report_mail_to", default=None) or address
    base_url = (Variable.get("life_dashboard_url", default=None) or "http://life.mynet").rstrip("/")

    msg = MIMEMultipart("alternative")
    msg["Subject"] = "最近の様子について"
    msg["From"] = address
    msg["To"] = to_addr
    msg.attach(MIMEText("ここ数日、いつもの生活リズムから離れている様子が続いています。\n" + base_url, "plain", "utf-8"))
    msg.attach(MIMEText(render_alert_html(result, base_url), "html", "utf-8"))
    with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=60) as s:
        s.login(address, password)
        s.send_message(msg)
    print(f"📧 見守りのメールを送信 → {to_addr}")
    return True


@flow(name="Condition Check", log_prints=True)
def condition_flow(target_date: str | None = None, backfill_days: int = 0, alert: bool = False,
                   backtest_now: bool = False):
    """手動実行・過去分の作り直し用。通常は日次FBの中で毎日呼ばれる。

    backfill_days > 0 なら target_date から遡って作り直す（画面の推移表示用）。
    alert=True なら、target_date で「警戒」に上がっていればメールする。
    backtest_now=True なら、予兆の当たり外れを今すぐ計算し直してログに出す（通常は30日ごとに自動）。
    """
    if target_date is None:
        target_date = (datetime.datetime.now(JST).date() - datetime.timedelta(days=1)).isoformat()
    if backtest_now:
        load_precursors(target_date, force=True)
    prev = previous_level(target_date) if alert else None
    result = evaluate_and_save(target_date, backfill_days)
    if alert:
        maybe_alert(result, prev)
    return result
