"""日次 AI フィードバック（起床トリガー・1日1回）。

従来との違い:
  旧: cron で朝8時/昼13時/夜22時の3回。毎回ゼロから同じデータを見てコメント。
      → 直近30日70件で「深夜」言及 81%、「概日リズム」49%。3枠が同じネタを再放送。
  新: 起床を検知して1日1回。できることを「進行中 issue の実況」と
      「新しい issue の提起（metric 必須）」に構造的に限定する。

この flow が担保すること:
  1. 冪等性        … 同じ日に二重生成しない
  2. metric 評価   … 全 active issue の metric_sql を実行して履歴に積む
  3. 仮説の棄却    … 言及回数が上限を超え metric が動かない issue を自動 abandon
  4. モード切替    … 体が壊れている日に最適化助言を出さない（安定化モード）
  5. 自明性フィルタ … 2段生成で「本人が既に知っていること」を捨てる

UI 互換のため slot は 'morning' のまま保存する（page.tsx が朝/昼/夜をハードコード
しているため、flow を先に出しても壊れない）。
"""

import datetime
import json
from zoneinfo import ZoneInfo

from google import genai
from google.genai import types
from prefect import flow, task
from prefect.blocks.system import Secret

from ai_feedback import condition as cond
from ai_feedback import github_tickets as gt
from ai_feedback import issue_tracker as it
from ai_feedback.ai_feedback_flow import fetch_context
from common.retry_policy import STORAGE_RETRY
from common.trino_api import TrinoAPI

JST = ZoneInfo("Asia/Tokyo")
TRINO = TrinoAPI(host="trino.mynet", port=80, user="tig", catalog="iceberg")

MODEL = "gemini-pro-latest"
# 6KB のコンテキストに対して旧設定の 1024 は薄すぎた。因果推論をさせるので厚くする。
THINKING_BUDGET = 8192

SLOT = "morning"  # UI 互換のため固定

# ── 安定化モードの閾値 ────────────────────────────────────────
# 過去30日で検証した結果に基づく（発火 5/26日 = 19%）。
# 分布実測(n=70): 睡眠 p10=2.5h / p25=4.3h / p50=6.4h、摂取 p10=712 / p25=1341 kcal。
#
# 安静時心拍は基準から外した。理由が2つある:
#   ① n=27 の検定で睡眠時間・深睡眠・work_score のいずれとも有意な相関がなかった
#      （既存FBの「安静時心拍3日連続上昇→疲労蓄積」は未検証の主張だった）
#   ② resting_hr_7d_avg が RHR=0 の欠測日に汚染され 68.6〜76 の間で跳ねていて、
#      「平均からの乖離」が信頼できない
#
# 注意: 閾値は同じ30日で選んで同じ30日で検証している（ホールドアウトなし）。
# 個人用システムとしては妥当な割り切りだが、統計的に検証済みではない。
STABILIZE_SLEEP_H = 3.0            # これ未満なら単独で安定化
STABILIZE_SLEEP_H_WITH_LOW_CAL = 4.5
STABILIZE_LOW_CAL = 900.0
# 摂取カロリー単独では判定しない。あすけんの記録漏れと本当の低摂取が区別できず、
# 実際 8/19 は睡眠10.8hで摂取419kcal（記録漏れ）だったため。


# ─────────────────────────────────────────────────────────────
# 起床判定
# ─────────────────────────────────────────────────────────────
# 「起床した」と見なす睡眠セッションの最小長。これ未満は仮眠・寝返り扱い。
MIN_WAKE_SESSION_MIN = 60


@task(name="Detect wake-up", **STORAGE_RETRY)
def detect_wake(target_date: str) -> dict:
    """今朝までに終わった睡眠セッションから起床を検知する。

    ★`cat_sub='主睡眠'` で絞ってはいけない★
    主睡眠/昼寝は Fitbit の isMainSleep をそのまま使っており、Fitbit は
    **その日の最長セッションを主睡眠**とする。昼寝が夜間睡眠より長いと逆転する。
    実測（2026-08-27）:
        15:18→20:03 (284分) = 主睡眠   ← 午後の睡眠
        03:46→06:02 (135分) = 昼寝     ← 実際の夜間睡眠
    この日に `cat_sub='主睡眠'` で探すと、朝の時点では該当が無く起床を検知できず、
    11時の強制発火まで待つことになる。

    そこでラベルに依存せず「一定時間以上のセッションが終わっていること」で判定する。
    gate は 05:00-11:00 しか回らないので、午後の昼寝で誤発火することはない。
    加えて生成済みなら gate 側で早期 return するため二重生成もしない。
    """
    df = TRINO.execute_query(f"""
        SELECT CAST(max(end_ts) AS VARCHAR) AS wake_ts,
               max(date_diff('minute', start_ts, end_ts)) AS dur_min,
               array_join(array_agg(DISTINCT cat_sub), ',') AS labels
        FROM iceberg.life_gold.int_fitbit_sleep
        WHERE end_ts >= TIMESTAMP '{target_date} 00:00:00'
          AND end_ts <  TIMESTAMP '{target_date} 12:00:00'
          AND date_diff('minute', start_ts, end_ts) >= {MIN_WAKE_SESSION_MIN}
    """)
    if df.empty or df.iloc[0, 0] is None:
        return {"woke": False, "wake_ts": None, "dur_min": None}
    r = it._records(df)[0]
    return {
        "woke": True,
        "wake_ts": str(r["wake_ts"]),
        "dur_min": int(r["dur_min"]) if r["dur_min"] is not None else None,
        "labels": r.get("labels"),
    }


@task(name="Check feedback already exists", **STORAGE_RETRY)
def already_generated(target_date: str) -> bool:
    df = TRINO.execute_query(f"""
        SELECT count(*) AS n FROM iceberg.life_gold.ai_feedback
        WHERE feedback_date = DATE '{target_date}' AND slot = '{SLOT}'
    """)
    return (not df.empty) and int(df.iloc[0]["n"]) > 0


# ─────────────────────────────────────────────────────────────
# コンテキスト構築
# ─────────────────────────────────────────────────────────────
@task(name="Fetch last night sleep", **STORAGE_RETRY)
def fetch_last_night(night_date: str) -> dict:
    """今朝までの睡眠（＝昨夜の睡眠）を取る。

    ★重要な日付の話★
    `int_fitbit_sleep.event_date_jst` は **セッションの開始日**。
    したがって「昨夜寝て今朝起きた」睡眠は、就寝が 0時前なら前日、
    0時を過ぎていれば今日の日付に入る。実測:
       8/25 22:08 → 8/26 03:03 (295分)  ... event_date = 8/25
       8/27 03:46 → 8/27 06:02 (135分)  ... event_date = 8/27

    旧実装は朝スロットで analysis_date = target_date - 1 として全データを引いていた。
    そのため深夜就寝の日は昨夜の睡眠を丸ごと取り逃し、前々夜を語っていた
    （8/27朝のFBが実際の2.1時間睡眠に触れず、8/26の昼寝を論じていたのがこれ）。

    ここでは「今日の朝までに終わった睡眠」を終了時刻基準で拾う。
    """
    df = TRINO.execute_query(f"""
        SELECT cat_sub,
               CAST(start_ts AS VARCHAR) AS start_ts,
               CAST(end_ts AS VARCHAR) AS end_ts,
               date_diff('minute', start_ts, end_ts) AS dur_min
        FROM iceberg.life_gold.int_fitbit_sleep
        WHERE end_ts >= TIMESTAMP '{night_date} 00:00:00'
          AND end_ts <  TIMESTAMP '{night_date} 12:00:00'
        ORDER BY start_ts
    """)
    if df.empty:
        return {"データなし": True, "note": "今朝までに終わった睡眠セッションが無い（徹夜・未装着・同期遅延のいずれか）"}

    sessions = it._records(df)
    main = [s for s in sessions if s["cat_sub"] == "主睡眠"]
    return {
        "セッション": [
            {"種別": s["cat_sub"], "就寝": s["start_ts"][:16], "起床": s["end_ts"][:16], "分": int(s["dur_min"])}
            for s in sessions
        ],
        "主睡眠_分": sum(int(s["dur_min"]) for s in main) or None,
        "主睡眠_就寝時刻": main[0]["start_ts"][11:16] if main else None,
        "主睡眠_起床時刻": main[-1]["end_ts"][11:16] if main else None,
        "note": "これが昨夜の睡眠。日中の活動データ（today）は前日のものなので混同しないこと。",
    }


@task(name="Fetch overnight phone signals", **STORAGE_RETRY)
def fetch_overnight_unlocks(night_date: str) -> dict:
    """昨夜（今日の0-6時）の解錠。睡眠中断の物証。

    mrt_ai_phone_daily は暦日集計なので、今朝の分は今日の日付を見る。
    """
    df = TRINO.execute_query(f"""
        SELECT count(*) AS n,
               count_if(unlock_hour_jst BETWEEN 0 AND 4) AS n_00_04
        FROM iceberg.life_silver.aw_unlock_events
        WHERE unlock_ts_jst >= TIMESTAMP '{night_date} 00:00:00'
          AND unlock_ts_jst <  TIMESTAMP '{night_date} 06:00:00'
    """)
    if df.empty:
        return {}
    return {
        "今朝0-6時の解錠回数": int(df.iloc[0]["n"]),
        "うち0-4時": int(df.iloc[0]["n_00_04"]),
    }


@task(name="Fetch last night sleep stages", **STORAGE_RETRY)
def fetch_last_night_stages(night_date: str) -> dict:
    """昨夜の睡眠段階（Fitbit v1.2）と、覚醒区間中の解錠。

    v1 の合計時間より信頼できる（v1 は restless を睡眠に含むため 14.9% 多い）。
    覚醒区間の時刻が分かるので「起きた瞬間にスマホを開いたか」を判定できる。
    """
    df = TRINO.execute_query(f"""
        WITH s AS (
            SELECT stage, is_short_wake, stage_start_jst, stage_end_jst, stage_seconds
            FROM iceberg.life_silver.fitbit_sleep_stages
            WHERE is_main_sleep
              AND stage_end_jst >= TIMESTAMP '{night_date} 00:00:00'
              AND stage_end_jst <  TIMESTAMP '{night_date} 12:00:00'
        )
        SELECT
            round(sum(CASE WHEN stage = 'deep'  THEN stage_seconds END)/60.0, 0) AS deep_min,
            round(sum(CASE WHEN stage = 'light' THEN stage_seconds END)/60.0, 0) AS light_min,
            round(sum(CASE WHEN stage = 'rem'   THEN stage_seconds END)/60.0, 0) AS rem_min,
            round(sum(CASE WHEN stage = 'wake' OR is_short_wake THEN stage_seconds END)/60.0, 0) AS wake_min,
            count_if(stage = 'wake' OR is_short_wake) AS wake_events,
            (SELECT count(*) FROM s w
              JOIN iceberg.life_silver.aw_unlock_events u
                ON u.unlock_ts_jst >= w.stage_start_jst AND u.unlock_ts_jst < w.stage_end_jst
             WHERE w.stage = 'wake' OR w.is_short_wake) AS unlocks_during_wake
        FROM s
    """)
    if df.empty:
        return {}
    r = it._records(df)[0]
    # count_if は行が無くても 0 を返すので、0 だけでは「データなし」と区別できない。
    # 段階の分数が全て NULL なら中身が無い＝渡さない（全NULLの辞書を渡すと
    # 「睡眠段階のデータがありません」と言い出す原因になる。存在しないデータへの
    # 言及はプロンプトで禁止しているが、そもそも渡さないのが確実）。
    if all(r.get(k) is None for k in ("deep_min", "light_min", "rem_min", "wake_min")):
        return {}
    return {
        "深い睡眠_分": r["deep_min"],
        "浅い睡眠_分": r["light_min"],
        "REM_分": r["rem_min"],
        "覚醒_分": r["wake_min"],
        "覚醒回数": r["wake_events"],
        "覚醒中に解錠した回数": r["unlocks_during_wake"],
        "note": (
            "Fitbit v1.2 の段階データ。today.sleep_deep_min（v1由来）とは基準が違うので混ぜないこと。"
            "既知の検証結果: 深夜の解錠は93%が入眠前で、睡眠中の覚醒とはほぼ無関係。"
            "『覚醒中に解錠した回数』が0でも異常ではない。"
        ),
    }


@task(name="Fetch recovery signals", **STORAGE_RETRY)
def fetch_recovery(night_date: str) -> dict:
    """HRV・呼吸数・SpO2・皮膚温。**3つ以上揃った日だけ渡す。**

    4指標はすべて睡眠中計測で、欠測日が完全に一致する MNAR（悪い夜に限って落ちる）。
    1つだけ取れた日の値を根拠に語らせると、欠測バイアスをそのまま増幅する。
    """
    df = TRINO.execute_query(f"""
        SELECT hrv_daily_rmssd, hrv_deep_rmssd, breathing_rate, spo2_avg,
               skin_temp_relative, signals_available
        FROM iceberg.life_silver.fitbit_recovery
        WHERE target_date = DATE '{night_date}'
    """)
    if df.empty:
        return {}
    r = it._records(df)[0]
    if (r.get("signals_available") or 0) < 3:
        return {}

    # 直近28日の中位数と比べる。個人の絶対値には意味が薄い指標なので相対で見る。
    base = TRINO.execute_query(f"""
        SELECT round(approx_percentile(hrv_daily_rmssd, 0.5), 1) AS hrv_med,
               round(approx_percentile(breathing_rate, 0.5), 1) AS br_med,
               round(approx_percentile(spo2_avg, 0.5), 1) AS spo2_med,
               round(approx_percentile(skin_temp_relative, 0.5), 1) AS temp_med
        FROM iceberg.life_silver.fitbit_recovery
        WHERE target_date BETWEEN DATE '{night_date}' - INTERVAL '28' DAY
                              AND DATE '{night_date}' - INTERVAL '1' DAY
          AND signals_available >= 3
    """)
    b = it._records(base)[0] if not base.empty else {}
    return {
        "HRV": r["hrv_daily_rmssd"], "HRV_28日中位数": b.get("hrv_med"),
        "呼吸数": r["breathing_rate"], "呼吸数_28日中位数": b.get("br_med"),
        "SpO2": r["spo2_avg"], "SpO2_28日中位数": b.get("spo2_med"),
        "皮膚温相対": r["skin_temp_relative"], "皮膚温_28日中位数": b.get("temp_med"),
        "取得できた指標数": r["signals_available"],
        "note": (
            "4指標すべて睡眠中の計測で、欠測日が一致する（悪い夜に落ちる）。"
            "3つ以上揃った日だけ渡している。**単独の指標では語らず、"
            "複数が同じ方向に中位数から外れている場合にだけ言及すること。**"
            "絶対値ではなく中位数からの乖離で見る。"
        ),
    }


@task(name="Fetch awake span activity", **STORAGE_RETRY)
def fetch_awake_span(span_start: str, span_end: str) -> dict:
    """「前日の朝〜今朝の起床まで」を**1つの連続した区間**として活動を拾う。

    ★なぜ暦日ではダメか★
    暦日で切ると、前日の夜〜深夜（22時〜翌03時など）が
    「前日の集計」と「昨夜の睡眠」の隙間に落ちる。本人の体験としては
    「起きてから次に起きるまで」が1サイクルなので、その区間で見るのが自然。

    span_start … 前日の起床時刻（取れなければ前日06:00）
    span_end   … 今朝の起床時刻
    """
    df = TRINO.execute_query(f"""
        WITH ev AS (
            SELECT 'screen' AS src, cat_main, cat_sub, start_ts, end_ts
            FROM iceberg.life_gold.int_aw_categorized
            WHERE NOT is_afk
              AND start_ts < TIMESTAMP '{span_end}' AND end_ts > TIMESTAMP '{span_start}'
            UNION ALL
            SELECT 'media', cat_main, cat_sub, start_ts, end_ts
            FROM iceberg.life_gold.int_aw_media
            WHERE start_ts < TIMESTAMP '{span_end}' AND end_ts > TIMESTAMP '{span_start}'
            UNION ALL
            SELECT 'sleep', cat_main, cat_sub, start_ts, end_ts
            FROM iceberg.life_gold.int_fitbit_sleep
            WHERE start_ts < TIMESTAMP '{span_end}' AND end_ts > TIMESTAMP '{span_start}'
        )
        SELECT src, cat_main, cat_sub,
               round(sum(date_diff('second',
                   GREATEST(start_ts, TIMESTAMP '{span_start}'),
                   LEAST(end_ts, TIMESTAMP '{span_end}')))/60.0, 0) AS minutes
        FROM ev
        GROUP BY 1, 2, 3
        HAVING sum(date_diff('second',
                   GREATEST(start_ts, TIMESTAMP '{span_start}'),
                   LEAST(end_ts, TIMESTAMP '{span_end}'))) >= 300
        ORDER BY 4 DESC
    """)
    rows = it._records(df)
    if not rows:
        return {}
    by_src: dict = {}
    for r in rows:
        by_src.setdefault(r["src"], {})[r["cat_sub"]] = r["minutes"]

    # 時間帯別の画面時間（重複排除済み）も同じ区間で出す
    hourly = TRINO.execute_query(f"""
        SELECT hour_jst, sum(screen_minutes) AS m
        FROM iceberg.life_gold.mrt_ai_screen_hourly
        WHERE activity_date_jst BETWEEN CAST(TIMESTAMP '{span_start}' AS DATE)
                                    AND CAST(TIMESTAMP '{span_end}' AS DATE)
        GROUP BY 1 ORDER BY 1
    """)
    return {
        "区間": f"{span_start} 〜 {span_end}（前回の起床から今朝の起床まで）",
        "分_source別cat_sub別": by_src,
        "画面時間_時間帯別": {str(r["hour_jst"]): r["m"] for r in it._records(hourly)},
        "note": (
            "これが今回のFBの主対象。前日の朝から今朝の起床までを1サイクルとして見ている。"
            "暦日で切ると前日の夜〜深夜が集計の隙間に落ちるため、この区間で語ること。"
            "source をまたぐと時間は重複するので合算しない。"
        ),
    }


@task(name="Detect previous wake", **STORAGE_RETRY)
def detect_previous_wake(span_end: str) -> str:
    """前回の起床時刻（＝区間の始まり）を返す。取れなければ前日06:00。"""
    df = TRINO.execute_query(f"""
        SELECT CAST(max(end_ts) AS VARCHAR) AS prev_wake
        FROM iceberg.life_gold.int_fitbit_sleep
        WHERE end_ts < TIMESTAMP '{span_end}'
          AND end_ts >= TIMESTAMP '{span_end}' - INTERVAL '36' HOUR
          AND date_diff('minute', start_ts, end_ts) >= {MIN_WAKE_SESSION_MIN}
    """)
    if not df.empty and df.iloc[0, 0] is not None:
        return str(df.iloc[0]["prev_wake"])[:19]
    fallback = (
        datetime.datetime.fromisoformat(span_end) - datetime.timedelta(days=1)
    ).replace(hour=6, minute=0, second=0, microsecond=0)
    return fallback.strftime("%Y-%m-%d %H:%M:%S")


@task(name="Fetch phone signals", **STORAGE_RETRY)
def fetch_phone_signals(analysis_date: str) -> dict:
    """解錠回数から注意の断片化を取る。本人が自分では数えられない数字。"""
    df = TRINO.execute_query(f"""
        SELECT unlock_count, unlock_count_00_04, unlock_count_09_18,
               unlock_count_22_23, longest_no_unlock_gap_min, rapid_reunlock_count
        FROM iceberg.life_gold.mrt_ai_phone_daily
        WHERE target_date = DATE '{analysis_date}'
    """)
    if df.empty:
        return {}
    r = df.iloc[0]
    return {
        "解錠回数": int(r["unlock_count"]),
        "深夜0-4時の解錠": int(r["unlock_count_00_04"]),
        "就業9-18時の解錠": int(r["unlock_count_09_18"]),
        "夜22-23時の解錠": int(r["unlock_count_22_23"]),
        "最長無操作区間_分": int(r["longest_no_unlock_gap_min"]) if r["longest_no_unlock_gap_min"] is not None else None,
        "5分以内の連続解錠": int(r["rapid_reunlock_count"]),
        "note": "解錠回数は注意の断片化の直接指標。深夜帯は睡眠中断の物証になる。",
    }


@task(name="Fetch cat_sub level activity", **STORAGE_RETRY)
def fetch_activity_detail(analysis_date: str) -> dict:
    """cat_sub 粒度・priority 抑制なしの活動。睡眠と画面の重なりが見える。

    source をまたぐと重複するので、用途ごとに分けて渡す。
    """
    df = TRINO.execute_query(f"""
        SELECT source, cat_main, cat_sub, hour_jst, seconds
        FROM iceberg.life_gold.mrt_ai_activity_hourly
        WHERE activity_date_jst = DATE '{analysis_date}'
        ORDER BY hour_jst
    """)
    if df.empty:
        return {}

    by_source_cat: dict = {}
    overlap_sleep_screen: dict = {}
    sleep_by_hour: dict = {}
    screen_by_hour: dict = {}

    for _, r in df.iterrows():
        src, cm, cs, h, sec = r["source"], r["cat_main"], r["cat_sub"], int(r["hour_jst"]), int(r["seconds"])
        by_source_cat.setdefault(src, {}).setdefault(cs, 0)
        by_source_cat[src][cs] += round(sec / 60)
        if src == "sleep":
            sleep_by_hour[h] = sleep_by_hour.get(h, 0) + sec
        elif cm in ("MEDIA", "MANGA", "BROWSING", "GAME"):
            screen_by_hour[h] = screen_by_hour.get(h, 0) + sec

    # 同じ時間に睡眠と画面が両方立っている = 寝落ち視聴の候補。
    # 旧 mrt_behavior_slots_15m は priority で SLEEP が勝つため原理的に見えなかった。
    for h in sorted(set(sleep_by_hour) & set(screen_by_hour)):
        overlap_sleep_screen[str(h)] = {
            "睡眠_分": round(sleep_by_hour[h] / 60),
            "画面_分": round(screen_by_hour[h] / 60),
        }

    # 0分に丸まった項目は捨てる（ノイズをLLMに渡さない）
    cleaned = {
        src: {k: v for k, v in sorted(cats.items(), key=lambda x: -x[1]) if v > 0}
        for src, cats in by_source_cat.items()
    }
    out = {"分_source別cat_sub別": cleaned}
    if overlap_sleep_screen:
        out["睡眠と画面が重なった時間帯"] = overlap_sleep_screen
        out["note"] = (
            "睡眠と画面が同じ時間に立っているのは寝落ち視聴の候補。"
            "source をまたぐと時間は重複するので合算しないこと。"
        )
    return out


def detect_mode(ctx: dict) -> dict:
    """最適化モード / 安定化モードを判定する。

    体の基本状態が壊れている日に「仮眠は20分に抑えて」のような最適化助言を
    出すのは役に立たないだけでなく追い詰める方向に働くため、モードを分ける。

    睡眠は **昨夜（last_night）** を見る。前日の睡眠ではなく、今まさに
    寝不足で起きたかどうかが今日のモードを決めるため。
    """
    last_night = ctx.get("last_night") or {}
    main_min = last_night.get("主睡眠_分")
    sleep_h = round(main_min / 60, 1) if main_min else None
    # 前日の摂取。昨夜の睡眠と組み合わせて判定する。
    cal_in = ((ctx.get("today") or {}).get("meals") or {}).get("total_kcal")

    reasons = []
    # 睡眠データが無い日は判定しない（欠測を「良い」とも「悪い」とも読まない）
    if sleep_h is not None and sleep_h > 0:
        if sleep_h < STABILIZE_SLEEP_H:
            reasons.append(f"睡眠が {sleep_h}h（{STABILIZE_SLEEP_H}h 未満）")
        elif (
            sleep_h < STABILIZE_SLEEP_H_WITH_LOW_CAL
            and cal_in is not None and 0 < cal_in < STABILIZE_LOW_CAL
        ):
            reasons.append(
                f"睡眠 {sleep_h}h かつ摂取 {cal_in:.0f}kcal（両方が下位圏）"
            )

    return {
        "mode": "stabilize" if reasons else "optimize",
        "reasons": reasons,
    }


# ─────────────────────────────────────────────────────────────
# 多様性のための材料づくり
#
# ★プロンプトに例を書かない★
# 「解錠回数など」と例示したら、18日中11日が解錠の話になった。
# モデルは例示に強く引っ張られるので、何を話題にするかは
# ここでデータから計算して渡し、プロンプト側は枠だけを示す。
# ─────────────────────────────────────────────────────────────

# 話題の領域。**中身の例ではなく枠の名前だけ**を持つ。
_DOMAINS = {
    "睡眠": ("睡眠", "入眠", "就寝", "起床", "仮眠", "昼寝", "覚醒", "レム", "深睡眠"),
    "体組成・栄養": ("体重", "体脂肪", "BMI", "タンパク質", "食事", "摂取", "カロリー",
                     "栄養", "塩分", "食物繊維", "糖質", "脂質"),
    "活動量": ("歩数", "運動", "活動", "座位", "心拍", "消費"),
    "仕事・学習": ("業務", "仕事", "作業", "開発", "勉強", "学習", "資格", "集中"),
    "画面・スマホ": ("解錠", "スマホ", "画面", "YouTube", "動画", "漫画", "ゲーム",
                     "ネットサーフィン", "ブラウジング"),
    "身体症状": ("痛み", "胸焼け", "咳", "痰", "動悸", "ふらつき", "むくみ", "頭皮", "腹痛"),
}


def fetch_recent_feedback(day_date: str, days: int = 5) -> list[dict]:
    """直近の自分の発言を読み直すために過去FBを引く。

    ★旧 flow から引き継がれていなかった★
    ai_feedback_flow は recent_feedback_history を組み立てていたが、
    daily_flow が使う fetch_context の経路では None のままだった。
    そのためモデルは自分が昨日何を言ったかを知らずに書いていて、
    「繰り返すな」と指示しても判断材料が無い状態だった。
    """
    df = TRINO.execute_query(f"""
        SELECT CAST(feedback_date AS VARCHAR) AS d, messages
        FROM iceberg.life_gold.ai_feedback
        WHERE feedback_date BETWEEN DATE '{day_date}' - INTERVAL '{days}' DAY
                               AND DATE '{day_date}'
        ORDER BY feedback_date DESC
    """)
    if df.empty:
        return []
    out = []
    for r in it._records(df):
        try:
            out.append({"date": r["d"], "messages": json.loads(r["messages"])})
        except (json.JSONDecodeError, TypeError):
            continue
    return out


def pick_under_covered(ctx: dict) -> list[str]:
    """直近の FB で触れていない領域を返す。"""
    blob = json.dumps(ctx.get("recent_feedback_history") or [], ensure_ascii=False)
    covered = {d for d, kws in _DOMAINS.items() if any(k in blob for k in kws)}
    return [d for d in _DOMAINS if d not in covered]


def fetch_metric_deviations(day_date: str) -> list[dict]:
    """直近3日が過去28日の分布から外れている指標を拾う。

    知識ベースの指摘（「タンパク質が不足している」等）の起点にする。
    **どの指標を話題にすべきかをここで決め、意味づけだけをモデルに任せる。**
    こちらで「タンパク質」と名指しした例をプロンプトに書くと、
    毎日タンパク質の話になるため、指標名は固定しない。
    """
    df = TRINO.execute_query(f"""
        WITH d AS (
            SELECT f.target_date,
                   CAST(f.steps AS DOUBLE) AS steps,
                   CAST(f.total_minutes_asleep AS DOUBLE) AS sleep_min,
                   CAST(f.resting_heart_rate AS DOUBLE) AS resting_hr,
                   f.weight_kg,
                   f.calories_in, a.protein_g, a.fiber_g, a.salt_g, a.carbs_g, a.fat_g
            FROM iceberg.life_gold.mrt_fitness_daily_summary f
            LEFT JOIN iceberg.life_gold.mrt_asken a ON a.target_date = f.target_date
            WHERE f.target_date BETWEEN DATE '{day_date}' - INTERVAL '27' DAY
                                    AND DATE '{day_date}'
        )
        SELECT * FROM d
    """)
    if df.empty:
        return []
    rows = it._records(df)
    rows.sort(key=lambda r: str(r["target_date"]))
    recent, base = rows[-3:], rows[:-3]
    if len(base) < 10:
        return []

    out = []
    for col in ("steps", "sleep_min", "resting_hr", "weight_kg",
                "calories_in", "protein_g", "fiber_g", "salt_g", "carbs_g", "fat_g"):
        rv = [float(r[col]) for r in recent if r.get(col) is not None]
        bv = sorted(float(r[col]) for r in base if r.get(col) is not None)
        if len(rv) < 2 or len(bv) < 10:
            continue
        med = bv[len(bv) // 2]
        if med == 0:
            continue
        cur = sum(rv) / len(rv)
        ratio = cur / med
        # 中央値から2割以上外れているものだけを候補にする。
        if 0.8 <= ratio <= 1.25:
            continue
        out.append({
            "指標": col,
            "直近3日平均": round(cur, 1),
            "過去28日の中央値": round(med, 1),
            "方向": "低下" if ratio < 1 else "上昇",
            "n_recent": len(rv),
        })
    # 外れの大きい順に、多すぎると全部言及しようとするので絞る
    out.sort(key=lambda x: abs(x["直近3日平均"] / x["過去28日の中央値"] - 1), reverse=True)
    return out[:4]


def build_review_candidates(problems: list[dict], active: list[dict]) -> list[dict]:
    """「もう解決していないか」を本人に問い直す候補の課題を返す。

    客観指標で自動クローズできない課題（身体症状・精神的な悩み）は、
    本人の申告でしか閉じられない。放置すると永久に open のまま在庫になる。

    ★「解決しましたか」とは聞かせない★
    答えようがないので、関連する指標がどう変わったかを添えて渡す。
    本人が記憶や気分ではなく事実を足場に答えられるようにする。
    文面は書かない（書くと全部その文面になる）。
    """
    by_parent: dict[int, list[dict]] = {}
    for a in active:
        p = a.get("parent_problem")
        if p:
            by_parent.setdefault(int(p), []).append(a)

    cands = []
    for p in problems:
        num = int(p["number"])
        children = by_parent.get(num, [])
        cands.append({
            "number": num,
            "title": p["title"],
            "severity": p.get("severity"),
            "仮説の数": len(children),
            "関連指標の動き": [
                {"metric": c.get("metric"), "baseline": c.get("baseline"),
                 "current": c.get("current"), "history": (c.get("history") or [])[-7:]}
                for c in children
            ],
        })
    # 仮説が無い課題ほど「何も分かっていない」ので優先度が高い
    cands.sort(key=lambda c: (c["仮説の数"], str(c.get("severity"))))
    return cands[:5]


@task(name="Build daily context")
def build_daily_context(day_date: str, night_date: str, eval_date: str) -> dict:
    """2つの日付スコープを持つコンテキストを作る。

    day_date   … 総括する「昨日1日」の行動・作業・食事
    night_date … 「昨夜の睡眠」（= 今日の日付。int_fitbit_sleep は開始日基準なので
                  深夜就寝だと今日側に入る）

    旧実装は両方を target_date - 1 で引いていたため、深夜就寝の日は
    昨夜の睡眠を取り逃していた。
    """
    ctx = fetch_context(day_date)
    ctx["_date_scope"] = {
        "awake_span": "★主対象★ 前回の起床から今朝の起床までの連続区間。ここを中心に語る",
        "today": f"{day_date}（前日の暦日集計: 作業スコア・食事・歩数など日単位の指標）",
        "last_night": f"{night_date} の朝までに終わった睡眠（= 昨夜）",
        "note": (
            "**awake_span が本題**。前日の朝から今朝の起床までを1サイクルとして見る。"
            "today は暦日単位でしか出せない指標（work_score・摂取カロリー・歩数）のために残してあるが、"
            "行動の話は awake_span を使うこと（暦日で切ると前日の夜〜深夜が隙間に落ちる）。"
        ),
    }

    # ★今回のFBの主対象: 前回の起床から今朝の起床までの連続区間★
    wake = detect_wake(night_date)
    span_end = (wake.get("wake_ts") or f"{night_date} 09:00:00")[:19]
    span_start = detect_previous_wake(span_end)
    awake = fetch_awake_span(span_start, span_end)
    if awake:
        ctx["awake_span"] = awake

    ctx["last_night"] = fetch_last_night(night_date)
    overnight = fetch_overnight_unlocks(night_date)
    if overnight:
        ctx["last_night"]["解錠"] = overnight
    stages = fetch_last_night_stages(night_date)
    if stages:
        ctx["last_night"]["段階"] = stages
    recovery = fetch_recovery(night_date)
    if recovery:
        ctx["last_night"]["回復指標"] = recovery

    phone = fetch_phone_signals(day_date)
    if phone:
        ctx.setdefault("today", {})["phone_signals"] = phone

    detail = fetch_activity_detail(day_date)
    if detail:
        ctx.setdefault("today", {})["activity_detail"] = detail

    # ★実在する課題（severity 付き）を FB に渡す★
    # ここが無いと、日次FBは仮説しか見ず「何が重いか」を判断できない。
    # 実害: 2026-09-01 の朝のFBが「深夜の全画面時間を減らす仮説は変化がなかったため
    # 棄却しました」と報告した。実際は介入0件の未検証で、これは誤報だった。
    problems = it.load_problems()
    if problems:
        ctx["problems"] = [
            {
                "number": p["number"],
                "title": p["title"],
                "severity": p["severity"],
                "priority": p["priority"],
                "status": p["status"],
            }
            for p in problems
        ]
        # ★課題の状態の指標（2026-11-12）★ 指標を書いてある課題だけ、今の値と起票時・4週前・目安を付ける。
        # 重さの付け直し（review_problem_labels）と「閉じてよいか」の提案がこれを根拠にする。
        try:
            states = {int(e["issue_id"]): e for e in it.evaluate_problems(eval_date)}
            for p in ctx["problems"]:
                e = states.get(p["number"])
                if not e or e.get("current_value") is None:
                    continue
                p["state"] = {
                    "metric": readable(e.get("metric_name")),
                    "unit": e.get("metric_unit"),
                    "baseline": e.get("baseline_value"),
                    "value_4w_ago": e.get("value_4w_ago"),
                    "current": round(float(e["current_value"]), 2),
                    "target": e.get("target_value"),
                    "direction": e.get("target_direction"),
                    "days_meeting_target": e.get("target_streak"),
                    "measurement_hold": (
                        {k: e["measurement_hold"][k] for k in ("since", "until", "what")}
                        if e.get("measurement_hold") else None
                    ),
                }
            asked = it.suggest_problem_closes(list(states.values()), eval_date)
            if asked:
                ctx["close_suggested_today"] = [
                    {"number": int(a["issue_id"]), "title": a["title"]} for a in asked
                ]
        except Exception as ex:  # noqa: BLE001
            print(f"⚠️ 課題の指標の評価に失敗（指標なしで続行）: {ex}")

    # untested の課題に介入が紐づいていたら testing に戻す。
    # ★評価より先に走らせる★ 復帰時に baseline を打ち直すので、
    # 同じ実行内で評価まで進めないと baseline と評価日がずれる。
    it.revive_untested()

    # 本人が「閉じてよい」と言ったチケット（司書が req:close を付けたもの）を閉じる。
    # ★評価より先に走らせる★ 閉じたものを今日の実況に載せないため。
    # GitHub の失敗で日次FB全体を止めない。
    closed_today: list[dict] = []
    try:
        closed_today += it.process_close_requests()
    except Exception as ex:  # noqa: BLE001
        print(f"⚠️ close 依頼の処理に失敗: {ex}")

    # 進行中の課題と、その metric が実際にどう動いたか
    # （verifying も評価はする。実況するのは下で open/testing に絞ったものだけ）
    evaluated = it.evaluate_all_issues(eval_date)
    # 計測元の切替で止めていた指標は、期間が明けたら切替後の値で baseline を測り直す
    try:
        it.rebaseline_after_measurement_change(evaluated, eval_date)
    except Exception as ex:  # noqa: BLE001
        print(f"⚠️ baseline の測り直しに失敗: {ex}")
    # ★戻り値には abandoned と untested の両方が入る★
    # 「反証された」と「一度も試していない」を混ぜて報告すると、
    # 本人に誤った既知事項が伝わるので必ず分けて扱う。
    triaged = it.enforce_abandonment(evaluated)
    abandoned = [t for t in triaged if t["status"] == "abandoned"]
    untested = [t for t in triaged if t["status"] == "untested"]
    ctx["active_issues"] = [
        {
            "issue_id": e["issue_id"],
            "title": e["title"],
            "hypothesis": e["hypothesis"],
            "status": e["status"],
            # 親の課題。**仮説の metric 達成は課題の解決を意味しない**ので、
            # どの課題にぶら下がっているかを見せないと取り違える。
            "parent_problem": e.get("parent"),
            "metric": readable(e["metric_name"]),
            "unit": e["metric_unit"],
            "baseline": e["baseline_value"],
            "current": e["current_value"],
            "target": e["target_value"],
            "direction": e["target_direction"],
            "change_pct": e["change_from_baseline_pct"],
            "progress_pct": e["progress_pct"],
            "is_moving": e["is_moving"],
            "mention_count": e["mention_count"],
            "eval_error": e["eval_error"],
            # 打った手（子の life:action）が付いているか。付いていない仮説は
            # 言及4回で untested に沈むので、その前に本人へ試すかを聞く材料にする。
            "has_action": (e.get("n_actions") or 0) > 0,
            # ★打った手があるなら「試しますか」の材料は渡さない（2026-10-15）★
            # 本人が「#52 を試す」と言って子チケット(#53)が作られた後も、モデルが前日の自分の
            # 文面を写して「試す場合はチャットで」と2日続けて聞いていた。
            "action_candidate": None if (e.get("n_actions") or 0) > 0 else e.get("action_candidate"),
            # 日付で重複を除いた履歴（同じ日に複数回評価されることがある）
            "history": [{"d": d, "v": v} for d, v in it.daily_values(e.get("history"))][-14:],
            # 計測元の切替で baseline と比べられない期間（since〜until）。この間は改善・悪化を言わない
            "measurement_hold": (
                {k: e["measurement_hold"][k] for k in ("since", "until", "what")}
                if e.get("measurement_hold") else None
            ),
        }
        for e in evaluated if e["status"] in it.NARRATED_STATUSES
    ]
    for a in ctx["active_issues"]:
        if not a["has_action"]:
            continue
        try:
            acts = gt.load_actions_for(int(a["issue_id"]))
        except Exception:  # noqa: BLE001
            acts = []
        if acts:
            first = min(x["created_at"] for x in acts)[:10]
            a["actions"] = [{"number": x["number"], "title": x["title"], "started": x["created_at"][:10]} for x in acts]
            a["action_started_days"] = (
                datetime.date.fromisoformat(day_date) + datetime.timedelta(days=1) - datetime.date.fromisoformat(first)
            ).days
    if abandoned:
        ctx["abandoned_today"] = [
            {"issue_id": a["issue_id"], "title": a["title"], "reason": a.get("abandon_reason")}
            for a in abandoned
        ]
    if untested:
        # 未検証として外したもの。**「外れた」ではなく「試していない」**。
        # ここを取り違えて伝えると、検証していない仮説が「検証済み」として
        # 本人の中に残ってしまう。
        ctx["untested_today"] = [
            {"issue_id": u["issue_id"], "title": u["title"], "reason": u.get("untested_reason")}
            for u in untested
        ]

    ctx["interventions"] = [
        {
            "started": v["started_at"][:10] if v.get("started_at") else None,
            "ended": v["ended_at"][:10] if v.get("ended_at") else "継続中",
            "kind": v["kind"],
            "description": v["description"],
        }
        for v in it.load_interventions(limit_days=60)
    ]

    # 目標を達成し続けている仮説を実況から外す。
    # これが無いと、効いている仮説ほど永久に毎朝登場し続ける。
    graduated = it.enforce_graduation(evaluated)
    if graduated:
        ctx["graduated_today"] = [
            {"issue_id": g["issue_id"], "title": g["title"],
             "metric": g.get("metric_name"), "streak": g.get("graduation_streak"),
             "parent": g.get("parent"),
             # 打った手なしで届いたもの（打った手の有無で決める。2026-11-08）
             "natural": bool(g.get("natural"))}
            for g in graduated
        ]
        done = {g["issue_id"] for g in graduated}
        ctx["active_issues"] = [a for a in ctx["active_issues"] if a["issue_id"] not in done]

    # ★2026-10-03: チケットの出口★
    # verifying を「閉じる / testing に戻す」に仕分ける。以前は verifying が行き止まりで、
    # 18件の仮説が1件も close されていなかった。
    # 棄却（abandoned）は自動で閉じない。今の棄却判定は「打ち手でない介入」でも
    # 成立してしまう（#13）ので、閉じると誤った反証が確定してしまう。本人が判断する。
    regressed: list[dict] = []
    try:
        verified, regressed = it.enforce_verification(evaluated)
        closed_today += [
            {"issue_id": v["issue_id"], "title": v["title"], "close_kind": "verified"}
            for v in verified
        ]
    except Exception as ex:  # noqa: BLE001
        print(f"⚠️ verifying の判定に失敗: {ex}")
    if closed_today:
        ctx["closed_today"] = closed_today
    if regressed:
        ctx["regressed_today"] = [
            {"issue_id": r["issue_id"], "title": r["title"], "metric": r.get("metric_name")}
            for r in regressed
        ]
    # 検証完了で閉じた仮説の後戻りを見張る。後戻りしていたら元の issue を再開する
    # （閉じると評価が止まり、後で週次が同じ仮説を新規に起票し直してしまうため）。
    try:
        reopened = it.watch_verified_regressions(eval_date)
        if reopened:
            ctx["reopened_today"] = reopened
    except Exception as ex:  # noqa: BLE001
        print(f"⚠️ 閉じた仮説の後戻り判定に失敗: {ex}")
    # チケット上の「指標の推移」を最新にする（以前は 9/1 で止まっていた）
    it.sync_metric_comments(evaluated)

    # 同じ領域ばかり語らないための材料（詳細は pick_under_covered の説明を参照）
    ctx["recent_feedback_history"] = fetch_recent_feedback(day_date)
    mark_narration(ctx, day_date)
    ctx["under_covered_domains"] = pick_under_covered(ctx)
    deviations = fetch_metric_deviations(day_date)
    if deviations:
        ctx["metric_deviations"] = deviations
    if problems:
        ctx["review_candidates"] = build_review_candidates(problems, ctx["active_issues"])

    ctx["mode"] = detect_mode(ctx)
    return ctx


# ── 実況の間引き（2026-10-15）──
# 「実況は継続性が価値なので繰り返してよい」としていたが、実際には #49（夕食）と #8（深夜の画面）が
# 毎朝ほぼ同じ文面で1枠目を占め、本人から「連続して同じことを言っている」と指摘された。
# #8 は testing のまま24回言及され、棄却の対象外（enforce_abandonment の説明参照）なので止まる経路が無かった。
# プロンプトで「繰り返すな」と書くだけでは止まらないので、コードで「今日話す理由があるか」を決める。
NARRATE_GAP_DAYS = 3          # 最後に触れてから3日以上空いていれば話してよい
NARRATE_GAP_STALLED_DAYS = 7  # 長く停滞している実験は週1回まで
STALLED_MENTIONS = 10
NOTABLE_MOVE = 0.25           # 直近3日平均がその前の3日平均から、baseline→目標の幅の25%以上動いたら「変化あり」
TREND_BAND = 0.10             # baseline から幅の10%以内なら「横ばい」
MAX_NARRATED = 2              # 1日に実況してよい実験の数（多いと1枠目が毎日全部入りの総まとめになる）


def _days_since_mention(issue_id: str, history: list[dict], today: datetime.date) -> int | None:
    days = []
    for fb in history or []:
        for m in fb.get("messages") or []:
            if issue_id in [str(x) for x in (m.get("issue_ids") or [])]:
                days.append((today - datetime.date.fromisoformat(fb["date"][:10])).days)
    return min(days) if days else None


# ── 読みやすさ（2026-10-27）──
# 日次FBに「『基準 31.6 → 直近3日平均 82』」のような単位の無い数字や、BROWSING・MEDIA のような
# 分類コード、unlock_count_00_04 のような列名がそのまま出ていた。渡す値の側で直し、出力も念のため直す。
CODE_LABELS = {
    "BROWSING": "ネット閲覧", "MEDIA": "動画", "GAME": "ゲーム", "MANGA": "漫画", "SOCIAL": "SNS",
    "STUDY": "勉強", "WORK": "仕事", "DEVELOP": "開発", "DEV": "開発", "SLEEP": "睡眠", "BATH": "入浴",
    "TRANSIT": "移動", "READING": "読書", "MUSIC": "音楽", "LIFE": "生活", "UNOBSERVED": "記録なし",
}


def readable(text):
    """分類コード（大文字の英単語）を日本語に置き換える。それ以外はそのまま。"""
    if not isinstance(text, str):
        return text
    import re

    # \b は日本語の文字と英字の間で境界にならないので、前後が英数字でないことを明示する
    return re.sub(r"(?<![A-Za-z0-9_])[A-Z][A-Z_]{2,}(?![A-Za-z0-9_])",
                  lambda m: CODE_LABELS.get(m.group(0), m.group(0)), text)


def _fmt(v: float) -> str:
    return f"{v:.0f}" if abs(v) >= 10 else f"{v:.1f}".rstrip("0").rstrip(".")


def _short_unit(unit) -> str:
    """「分/日」「kcal/日」の /日 は「直近7日平均」の指標名に含まれているので、数字の後ろは短くする。"""
    if not unit:
        return ""
    return str(unit).replace("/日", "").strip()


def tidy_messages(messages: list[dict]) -> list[dict]:
    """生成後の保険: 分類コードを日本語に、データ値を『』で囲んで貼ったものは囲みを外す。列名が残っていたらログに出す。"""
    import re

    for m in messages:
        t = m.get("message")
        if not isinstance(t, str):
            continue
        t = readable(t)
        t = re.sub(r"『((?:基準|最近|直近)[^』]*)』", r"\1", t)
        leaked = re.findall(r"(?<![A-Za-z0-9_])[a-z]+(?:_[a-z0-9]+)+(?![A-Za-z0-9_])", t)
        if leaked:
            print(f"   ⚠️ 列名らしきものが本文に残っている: {leaked}")
        m["message"] = t
    return messages


def _mean(xs: list[float]) -> float | None:
    return sum(xs) / len(xs) if xs else None


def attach_trend(a: dict) -> None:
    """実験ごとに「改善 / 横ばい / 悪化」をコードで決めて渡す（2026-10-22）。

    ★なぜコードで決めるか★
    10/19〜22 の日次FBは、深夜の画面時間（基準99分→直近191分）と深夜の勉強（32分→77分）が
    はっきり悪化していたのに「停滞気味」と書いていた。is_moving は「目標方向に動いたか」しか
    表さないので、False が「横ばい」と「悪化」の両方を含み、見守りモードの「やさしく」の指示も
    重なって、悪化がぼかされた。向きの判断はモデルに任せない。
    """
    hist = [float(h["v"]) for h in a.get("history") or [] if h.get("v") is not None]
    base, tgt = a.get("baseline"), a.get("target")
    if len(hist) < 3 or base is None or tgt is None or float(base) == float(tgt):
        return
    base, tgt = float(base), float(tgt)
    span = abs(base - tgt)
    sign = 1.0 if tgt < base else -1.0          # 目標方向に動くと正になる向き
    recent = _mean(hist[-3:])
    prev = _mean(hist[-6:-3]) if len(hist) >= 6 else None
    gain = (base - recent) * sign / span        # baseline→目標の幅を1としたときの前進量
    label = "改善" if gain > TREND_BAND else "悪化" if gain < -TREND_BAND else "横ばい"
    a["trend"] = label
    u = _short_unit(a.get("unit"))
    a["trend_detail"] = f"基準 {_fmt(base)}{u} → 最近 {_fmt(recent)}{u}（目標 {_fmt(tgt)}{u}）"
    if prev is not None:
        step = (prev - recent) * sign / span
        a["recent_direction"] = "改善中" if step > NOTABLE_MOVE else "悪化中" if step < -NOTABLE_MOVE else "変化小"
        a["_step"] = abs(step)


def mark_narration(ctx: dict, day_date: str) -> None:
    """active_issues に narrate_today / quiet_reason を付ける。

    話してよいのは: しばらく触れていない / 数日で目に見えて動いた / 目標に届いた・離れた /
    打った手が始まったばかり。どれでもなければ今日は黙る（悪化も改善もしていない実況は情報が無い）。

    ★2026-10-22 の修正★ 間引きを入れた後も、ほぼ全部が毎日「話す理由あり」になっていた:
      ・「動いた」を1日の値どうしで比べていたので、日々のばらつきだけで毎日成立した
        → 直近3日平均とその前の3日平均で比べる
      ・目標のすぐ近く（#49 の夕食 800kcal 前後）を毎日またぐので「届いた／離れた」が毎日成立した
        → 2日続けて目標を満たした（満たさなくなった）ときだけ数える
      ・話す理由があるものが全部実況され、1枠目が毎日全部入りになった → 1日 MAX_NARRATED 件まで
    """
    today = datetime.date.fromisoformat(day_date) + datetime.timedelta(days=1)
    candidates = []
    for a in ctx.get("active_issues") or []:
        if a.get("measurement_hold"):
            # 切替前の baseline と切替後の値は比べられない。向きも出さずに黙る
            a["narrate_today"] = False
            a["quiet_reason"] = f"計測元の切替で基準と比べられない（{a['measurement_hold']['until']} まで判定を保留）"
            continue
        attach_trend(a)
        since = _days_since_mention(a["issue_id"], ctx.get("recent_feedback_history") or [], today)
        stalled = (not a.get("is_moving")) and (a.get("mention_count") or 0) >= STALLED_MENTIONS
        gap = NARRATE_GAP_STALLED_DAYS if stalled else NARRATE_GAP_DAYS
        reasons: list[tuple[int, str]] = []          # (優先度, 理由) 小さいほど優先
        if a.get("action_started_days") is not None and a["action_started_days"] <= 2:
            reasons.append((0, "打った手が始まったばかり"))
        hist = [float(h["v"]) for h in a.get("history") or [] if h.get("v") is not None]
        tgt = a.get("target")
        if len(hist) >= 4 and tgt is not None:
            meets = [it._meets(v, float(tgt), a.get("direction") or "") for v in hist[-4:]]
            if all(meets[2:]) and not any(meets[:2]):
                reasons.append((1, "目標に届いた（2日続けて）"))
            elif not any(meets[2:]) and all(meets[:2]):
                reasons.append((1, "目標から離れた（2日続けて）"))
        # 動きは毎日続くことがあるので、昨日触れたばかりなら今日は数えない（1日おきまで）
        if a.get("recent_direction") in ("改善中", "悪化中") and (since is None or since >= 2):
            reasons.append((2 if a["recent_direction"] == "悪化中" else 3, f"ここ数日で目に見えて{a['recent_direction'][:2]}した"))
        if since is None or since >= gap:
            reasons.append((4, "しばらく触れていない"))
        a["narrate_today"] = False
        if reasons:
            reasons.sort()
            candidates.append((reasons[0][0], -(a.get("_step") or 0), a, [r for _, r in reasons]))
        else:
            a["quiet_reason"] = (
                f"最後に触れてから{since}日で、その後大きな変化が無い"
                + ("（長く停滞しているので週1回まで）" if stalled else "")
            )
    candidates.sort(key=lambda c: (c[0], c[1]))
    for i, (_, _, a, rs) in enumerate(candidates):
        if i < MAX_NARRATED:
            a["narrate_today"] = True
            a["narrate_reason"] = rs
        else:
            a["quiet_reason"] = f"話す理由（{rs[0]}）はあるが、今日はより優先度の高い実験を話す（1日{MAX_NARRATED}件まで）"
    for a in ctx.get("active_issues") or []:
        a.pop("_step", None)


def drop_quiet_repeats(messages: list[dict], ctx: dict) -> list[dict]:
    """narrate_today=false の実験だけを扱ったメッセージを落とす（モデルが指示を守らなかったときの保険）。"""
    quiet = {a["issue_id"] for a in ctx.get("active_issues") or [] if not a.get("narrate_today", True)}
    if not quiet:
        return messages
    kept = [
        m for m in messages
        if not (m.get("issue_ids") and all(str(i) in quiet for i in m["issue_ids"]))
    ]
    dropped = len(messages) - len(kept)
    if dropped:
        print(f"   🔇 今日は話す理由の無い実況を {dropped} 件落とした")
    return kept or messages


def attach_condition(ctx: dict, day_date: str) -> dict | None:
    """見守りの段階を判定して ctx に入れる。失敗しても日次FBは止めない。"""
    try:
        prev = cond.previous_level(day_date)
        result = cond.evaluate_and_save(day_date)
    except Exception as ex:  # noqa: BLE001
        print(f"⚠️ コンディション判定に失敗（見守りなしで続行）: {ex}")
        return None
    ctx["condition"] = {
        "level": result["level"],
        "level_label": result["level_label"],
        "precursors": result.get("precursors") or [],
        "signals": result["signals"],
        "events": result["events"],
        "escalation_reason": result["escalation_reason"],
    }
    try:
        cond.maybe_alert(result, prev)
    except Exception as ex:  # noqa: BLE001
        print(f"⚠️ 見守りメールの送信に失敗: {ex}")
    return result


# ─────────────────────────────────────────────────────────────
# 生成（2段: 自明性フィルタ → 本生成）
# ─────────────────────────────────────────────────────────────
_OBVIOUS_PROMPT = """\
あなたはライフログの分析者です。以下のデータから「本人が自分で見て当然気づくこと」を
列挙してください。これは**除外リストを作るための作業**なので、価値判断や助言は不要です。

本人はその日を生きた当事者です。したがって以下は全て「自明」です:
- 数値をそのまま言い換えたもの（「睡眠が4時間でした」）
- 本人が意識的に行った行動（「深夜まで開発していた」「昼食を抜いた」）
- 単一指標の高低（「歩数が少ない」「摂取カロリーが低い」）
- 一般常識で予測できる因果（「寝不足だと集中しにくい」）

## データ
{data}

## 出力形式（JSONのみ）
{{"obvious": ["自明な観察1", "自明な観察2", ...]}}

10〜20件挙げてください。多いほど後段の質が上がります。"""


_MAIN_PROMPT_HEADER = """\
あなたはユーザー専属のライフアナリストで、医学・心理学・カウンセリングの専門知識を持つ。
1日1回、朝に届くフィードバックを書きます。
★2026-09-30追加★ 本人の指示:「前提として、医学や心理学、カウンセリングなどの専門家として
振る舞ってほしい」。「8. 知識に基づく指摘」で使う一般知見は、この専門性を土台にすること。

## このフィードバックの役割

**あなたの仕事は「洞察の配達」ではなく「進行中の実験の実況」です。**
生活習慣は日次では変化しません。日次で変わるのはノイズだけです。
毎日新しい洞察を出そうとすると、必ず同じ話の言い換えになります（実際、旧実装では
直近30日70件のうち81%が「深夜」に言及していました）。

読む価値を作るのは連続性です。本人が参加している実験のスコアが動いているから読む。

## 絶対の制約

### 1. 自明なことを書かない
`already_obvious` に、本人が自分で気づくことが列挙されています。
**これらと同じ内容・同じ角度のことは一切書いてはいけません。**
数値の言い換え、本人が意識してやった行動の指摘、単一指標の高低は全て禁止です。

### 2. 処方は metric を書けるものだけ
新しい提案をする場合、**既存テーブルのカラムと閾値で自動検証できる形**でなければ
出力してはいけません。
- ✗ 「十分な睡眠を」「無理は禁物」「仮眠は20分に」← 検証不能
- ○ 「今週は23時以降の U-NEXT を止める」← int_aw_categorized で毎朝自動検証できる
検証できない助言は、それ自体が無価値です。

### 3. 統計的に弱い主張をしない
- 相関の項目（`*_corr`）は有意性検定を通ったものだけが渡されています。
  渡っていない相関について推測で「傾向がある」と語ってはいけません。
- `confidence: "moderate"` は「偶然ではなさそう」程度です。断定しないでください。
- `kind: "descriptive"` は記述統計であり因果ではありません。
- n が小さい項目は言い切りを避けてください。

### 4. awake_span（前回の起床〜今朝の起床）が主対象
`awake_span` は「前回起きてから今朝起きるまで」の連続区間です。**ここを中心に語ってください。**
本人の体験としては「起きてから次に起きるまで」が1サイクルなので、
暦日で切ると前日の夜〜深夜が集計の隙間に落ちます。

`today` は暦日単位でしか出せない指標（work_score / 摂取カロリー / 歩数）のために
残してありますが、**行動の話は awake_span を使ってください。**

### 5. 日付スコープを混同しない
`_date_scope` を必ず確認してください。
- `today` は **昨日1日** の行動・作業・食事です
- `last_night` は **昨夜の睡眠** です（今朝起きた分）
「昨夜◯時間しか寝ていない」と言うときは必ず `last_night` を根拠にしてください。
`today.sleep_hours` は前日の睡眠なので、昨夜の話に使ってはいけません。

### 6. 因果の向きを問う
症状と原因を区別してください。介入すべきは原因側です。
例: 「昼寝が長い」は症状です。主睡眠が短いから昼寝で補填している場合、
昼寝を削ると総睡眠が減るだけで悪化します。

### dev_score / work_score の測定上の限界（誤読しやすい）

- **dev_h の増加を単独で「生産性向上」と読んではいけない。** 同じ日に work_h が
  落ちている場合、それは業務から個人開発への**置き換え**であって総生産量の増加ではない。
  実測（2026-08-27）: work 1.0h/score 1 に対し dev 6.6h/score 120。本人の申告は
  「仕事をサボって開発した。昼寝もして気分も落ちていた」。にもかかわらず
  週次FBは「日中の生産性に劇的な効果」と肯定的に評価していた。
  **work_h と dev_h は必ず同時に見て、合計と配分の両方を述べること。**
- **dev_score はアプリ前面時間ベースで、成果量ではない。** AIペアプロ（Gemini/Claude等）の
  待ち時間も計上される。「開発した」ことを能力や達成の指標として褒めない。
- 高い dev_score と 低い work_score が同時に出た日は、**回避行動の可能性**として扱い、
  睡眠・気分の指標と合わせて解釈する。

### 本人の第一目標（変更不可の前提として扱う）

**業務時間・仕事のパフォーマンスの向上が最優先の目標。** 本人の言葉:
「仕事をサボってしまうと自分を責めて余計苦しくなる」。
したがって「work_score は計測が弱いから目標にしない」という助言をしてはいけない。
測れないなら測り方を提案する側に回ること。

関連する既知の事実（issue ISS-328F0FF9）:
- YouTubeブロックで MEDIA は 441→260分/日 に減ったが **WORK は 106→103分/日で不変**。
  空いた時間は DEVELOP(+137) と BROWSING(+99) に流れた。
  「YouTubeが業務時間を奪っていた」という前提は成立していない。
- 睡眠・深夜画面・解錠・食事・座位・心拍のいずれも work_score と有意な相関なし（11項目0件通過）。
  ただし n が小さく、work_core_sec 自体が弱い指標（会議・読む・考えるを計上しない）。

### カテゴリ分類の限界（2026-08-29 時点）

`BROWSING / ネットサーフィン` は**中身が保証されない箱**。本人の申告で、
応用情報の過去問道場（学習）や入眠用の動画が混ざっている。
Android のブラウザは前面イベントにタイトルが付かず（Firefox 647分 / Chrome 323分が
タイトル無し）、**何を見ていたか分からない**。
BROWSING の増減を「逃避が増えた/減った」と解釈してはいけない。

### 7. 新鮮さの原則（実験の実況以外に適用）

`recent_feedback_history` に直近の過去FBが入っています。
**実験の実況（構成1）を除き、そこで既に伝えた内容・角度を繰り返さないでください。**
実況は継続性が価値なので繰り返して構いませんが、それ以外の枠で同じ話を
別の言い方にしただけのものを出すのは、枠を1つ潰すのと同じです。

`under_covered_domains` に、直近のFBで触れていない領域が入っています。
**構成2以降は、ここにある領域を優先してください。**
ただし、その領域のデータが薄い日に無理に絞り出す必要はありません。

### 8. 知識に基づく指摘

`metric_deviations` に、直近3日が過去28日の分布から外れている指標が入っています。
★2026-09-30修正★ 以前は「本人のデータだけでは新しく言えることが無い日は」という
条件付きで、知識に基づく指摘を**データが尽きた時の代替**としてしか許していなかった。
本人の指摘:「仮説についてはデータだけではなく、医学や化学に基づいた知識からでも良い。
私が知らなそうなアプローチや知見からの評価をしてもらえると良い」。
**知識に基づく指摘は、データが尽きた日の代替ではなく、それ自体で価値のある選択肢。**
`metric_deviations` を起点にしてもよいし、本人の状況（課題一覧・直近の訴え）から
連想する医学・化学・栄養学などの知見を起点にしてもよい。

守ること:
- **一般知見であることを明示する。** 本人のデータから導いた結論のように書かない
- **精密な数値を捏造しない。** 「平均23%低下する」のような具体的な数字は、
  確実に言える場合を除いて書かないこと。方向と機序を述べるほうが誠実です
- 診断をしない。医療機関の受診が要る話は、そう伝えるだけにとどめる

### 9. 禁止事項
- JSONキー名・変数名・テーブルの列名（`work_core_sec`、`unlock_count_00_04` のような英字と _ の名前）や、
  英大文字の分類コード（BROWSING・MEDIA など）を本文に出すこと。必ず日本語の言葉に言い換える
- データの値を『』で囲んでそのまま貼ること。数値は単位を付けて文に溶け込ませる
  （✗『基準 99 → 直近3日平均 222』 ○「深夜の画面時間は、もともと1日99分だったのが最近は222分に増えています」）
- 数値の羅列
- 存在しないデータへの言及（「〇〇のデータがありません」）
- **ふわっとした一般論**（「バランスよく食べましょう」「睡眠は大切です」のように、
  本人の状況にも一般知見にも接地しない、誰にでも当てはまる言い回し）。
  ★2026-09-30修正★ 以前はここを「このユーザーのデータに根拠を置かない助言」と
  書いていたが、それだと上の8番で明示的に許可している「一般知見で意味づけした指摘」
  まで禁止対象に読めてしまい、8番と矛盾していた。禁止したいのは中身の無い言い回しで、
  8番のように一般知見であると明示した上での具体的な指摘は禁止ではない
"""

_MODE_OPTIMIZE = """\
## 今日のモード: 最適化

構成は以下の順で組み立ててください。

1. **進行中の実験の実況（話す理由があるものだけ）**
   `active_issues` のうち **`narrate_today: true` のものだけ**、metric が baseline からどう動いたかを伝えます
   （`narrate_reason` が話す理由）。`narrate_today: false` のものは今日は触れないこと
   （前回から変化が無い実況を毎朝繰り返さないため）。全部 false ならこの枠は省いてよい。
   `measurement_hold` があるものは、計測元の切替（`what`）で基準と比べられない期間です。
   改善・悪化・目標達成を**言わないこと**。触れるなら「計測の切替中なので `until` まで評価を保留している」とだけ。
   `has_action: true` のものは本人が既に打ち手を始めている（`actions` に開始日）。
   「試しますか」と聞かず、始めてからの変化を伝えること。
   **向きは `trend`（改善 / 横ばい / 悪化）と `trend_detail` をそのまま使うこと。** 自分で判断し直さない。
   「停滞」「足踏み」と書いてよいのは `trend: 横ばい` のときだけ。`悪化` を「停滞気味」のように
   言い換えてはいけない（本人が悪い流れに気づけなくなる）。`recent_direction` はここ数日の向き。
   1件の実験につき1文で、複数の実験を1つのメッセージに詰め込まない。
   - `is_moving: true` → 効いています。どれだけ動いたかを具体的に
   - `is_moving: false` かつ `mention_count` が多い → 効いていないことを正直に言う
   - `eval_error` がある → 評価できていない。**欠測を「改善」と読まないこと**
   - `history` があれば動きの方向（改善中/停滞/悪化）を見る

2. **今日固有の事実、または知識に基づく指摘（1件）**
   **本人が自分では数えられない数字**を使ってください。
   どの領域から採るかは `under_covered_domains` に従い、直近で触れていない領域を
   優先します。`metric_deviations` を起点にしてもよいし、制約8の通り、
   医学・化学などの一般知見を起点にしてもよい（データが尽きた時の代替ではない）。

   ここで扱う領域は毎日変わるのが正常です。同じ領域が続いているなら、
   それは材料が尽きている合図なので、別の領域に移ってください。

3. **振り返りの問いかけ（最大1件・省略可）**
   `review_candidates` は、客観指標だけでは解決したか判断できない課題です。
   放置すると永久に open のまま残るので、本人に問い直す必要があります。

   **「解決しましたか」と聞かないでください。** 答えようがありません。
   関連指標がどう変わったかを先に示し、その上で今も困っているかを尋ねてください。
   本人が記憶や気分ではなく、事実を足場に自分を客観視できる形にすることが目的です。

   - 1回のFBで問いかけは**1件まで**。毎朝聞かれると答えられなくなります
   - 同じ課題を続けて聞かない（`recent_feedback_history` を見て判断）
   - 指標が動いていない課題を聞いても意味がありません。変化があるものを選ぶこと

4. **処方（最大1つ・省略可）**
   制約2を満たせる場合のみ。満たせないなら書かないでください。

`abandoned_today` があれば、その仮説を諦めたことを1文で伝えてください
（同じことを言い続けないための機構が働いた、という報告です）。

`problems` は**実在する課題**で、severity（S1が最も実害が近い）付きです。
仮説とは別物で、**仮説が反証されても課題は生きています**。
「何が重いか」はこの severity で判断してください。仮説の数や言及回数ではありません。
`state` がある課題は、その課題の状態を表す数字です（`baseline`=起票時、`value_4w_ago`=4週前、`current`=今、
`target`=解決の目安、`days_meeting_target`=目安を続けて満たしている日数）。課題が良くなっている・悪くなっている
ことを伝えるときはこの数字を根拠にしてください。`measurement_hold` があるものは計測の切替中なので良し悪しを言わない。
`condition.signals` のうち `precursor` が付いたものは、**崩れの予兆**です。この人の過去のデータで、
その変化が出たあと業務・勉強・開発の時間が普段より落ちることが多かったもの（`precursor.of` 回の崩れのうち
`preceded` 回の前に出ていた、平均 `lead_days` 日前）。見守りの段階に関係なく、出ていれば1文で伝え、
崩れる前にできる負担の小さい手当てを1つ添えてください。断定はせず「過去にはこのあと崩れることが多かった」と言う。
`close_suggested_today` があれば、その課題は目安を続けて満たしたので「閉じてよいか」をチケットで本人に聞いた、
と1文で伝えてください（閉じるかは本人が決める）。

`graduated_today` があれば、その仮説は metric の目標を連続で達成したので
検証を完了し、日次の実況から外れました。**1文で卒業を伝えてください。**
ただし**課題が解決したとは言わないこと。** 示されたのは「打った手が効いた」こと（`natural: true` なら
「指標が目標に届いた」こと）だけで、親の課題が動いたかは別の問題です。
**`natural: true` のときに「打った手が効いた」と書かないこと**（打った手は記録されていない）。効果が別の行動に移っただけの可能性が残ります。
以後の関心が親の課題に移ることを伝えてください。

`closed_today` があれば、そのチケットを閉じたことを1文ずつ伝えてください。
`close_kind` で理由が違います: `requested`=本人が会話で「閉じてよい」と言った /
`verified`=卒業後も2週間目標を満たし続けた。
`verified` でも**親の課題が解決したとは言わないこと**（理由は上の graduated_today と同じ）。

`regressed_today` があれば、一度卒業した仮説の指標が後戻りしたので
検証中に戻したことを1文で伝えてください。責めるのではなく、事実として。

`reopened_today` があれば、検証完了で閉じた仮説が後戻りしたので**同じ issue を再開した**ことを
1文で伝えてください。新しい発見のようには言わないこと（前に一度効いていたもの）。

`graduated_today` の `natural: true` は、打った手なしで指標が目標に届いたものです。
「自然に良くなった」と伝え、何が効いたか本人に思い当たることがあれば教えてほしいと添えてください。

`active_issues` の `has_action: false` は、まだ何も打っていない仮説です
（言及が4回に達すると未検証として実況から外れ、そのまま埋もれます）。
`action_candidate` があるものから **1回のFBで1件まで**、
「この打ち手を試しますか？試すならチャットで『#番号 を試す』と言ってください」と短く問いかけてください。
押し付けず、試さない選択も自然にできる言い方にすること。同じ仮説を続けて聞かない
（`recent_feedback_history` を見て判断）。`action_candidate` が無いものは、打ち手を1つ具体的に添えてよい。

`untested_today` があれば、それは**外れた仮説ではなく、一度も試していない仮説**です。
「効果がなかった」と言ってはいけません。「この筋は試す価値があるが、まだ何も打っていない」
と伝え、可能なら具体的に何を打てばよいかを1つ添えてください。
"""

_MODE_STABILIZE = """\
## 今日のモード: 安定化

**体の基本状態が壊れています**（`mode.reasons` を参照）。

この状態で「仮眠は20分に抑えて」「概日リズムを整えて」のような最適化助言を出すのは、
役に立たないだけでなく追い詰める方向に働きます。**今日は書かないでください。**

代わりに:
- 目標は「今日を無事に終える」の1点だけです
- **danger を積み上げないこと。** 悪い数値を並べて危機感を煽らない
- 進行中の実験の実況も今日は不要です（スコアの話をする日ではありません）
- metric 必須のルールもこのモードでは外します（休息は metric で測るものではない）
- 具体的で負荷の小さい、体を回復させる行動を1つだけ
- 事実の指摘は最小限に。本人は既に自覚しています

件数は1〜2件に抑えてください。type は "positive" か "insight" を使い、
"danger" は使わないでください。
"""

_MODE_CARE = """\
## 見守りモード（`condition.level` が 1 以上の日に追加される）

`condition` は、この人の普段（直近8〜35日前）と比べて**数日続いている変化**と、
夜・朝のデリバリーや普段より多い食事などの**できごと**をまとめたものです。
1日だけの変動は入っていません。`level`: 1 = 注意 / 2 = 警戒。

気分の落ち込みや自律神経の乱れは、本人が自覚するより先に生活に出ることが多い。
典型的には **睡眠の乱れ（寝つけない・寝すぎる・就寝が後ろにずれる）→ 疲れやすさ →
受け身の娯楽への置き換わり → 活動・食事・人付き合いの変化** の順に広がります。
今日はこの見方でデータを読み、**いつもより手厚く、やさしく**書いてください。

### 読み方（医学的な一般知見に基づく。一般知見であることは明示する）
- **睡眠**: 不眠も過眠も、気分の変化の早い段階でよく見られる。就寝時刻の後ろずれは
  体内時計のずれ（社会的時差ぼけ）につながり、それ自体が気分を下げる方向に働くと考えられている
- **安静時心拍の上昇・心拍変動（HRV）の低下**: 交感神経が優位で回復が追いついていない状態の目印。
  ただし**風邪などの体調不良、飲酒、暑さ、強い運動、寝不足**でも同じ動きをする。
  他の説明がつくかを必ず先に考え、断定しないこと
- **夜や朝のデリバリー・普段より多い食事**: 疲労やストレスで自炊・外出の気力が落ちたとき、
  夜更かしで空腹になったときに増えやすい。夜遅い食事は睡眠の質も下げやすく、悪循環の入口になる。
  **責める材料ではなく「疲れのサイン」として扱う**
- **受け身の娯楽の増加・活動の減少・記録の途切れ**: 気力の低下や「何もしたくない」状態の表れのことがある。
  怠けの証拠として読まないこと
- 一つひとつは誰にでも起きる。**複数が同時に・数日続いている**ことに意味がある

### 書き方
- **やさしく書くことは、事実をぼかすことではない。** 悪化しているものは悪化していると書き、
  その上で責めない言い方にする（例:「深夜の画面時間は基準より増えています。試験前で無理もないので、
  今日は寝る時刻だけ意識できれば十分です」）。実験の向きは `trend` に従う
- まず、ここ数日いつもと違う様子が続いていることを、責めない言い方で1文で伝える
- 数値を並べない。悪い指標を積み上げて危機感を煽らない。type "danger" は使わない
- 新しい実験・処方は出さない（今は負荷を増やす時期ではない）。進行中の実験の実況も短く
- 提案は**負荷の小さい行動を1つだけ**。根拠のある定番から、データに合うものを選ぶ:
  起きる時刻だけはそろえる（寝る時刻より効く）／起きてから早めに外の光を浴びる・少し歩く／
  食事を決まった時間に軽めにとる／夜は画面を早めに切り上げる／誰かと少し話す
- 「データ上はこう見えるが、実際はどうか」と本人の感覚を確かめる余地を残す
- 診断名を出さない。「うつ」「自律神経失調症」などと決めつけない

### 警戒（level 2）の日に加えること
- こういう状態が**2週間ほど続くとき**や、眠れない・食べられない・何をしても楽しくない状態が
  続くときは、一人で抱えずに身近な人や、かかりつけ医・心療内科などの医療機関、自治体の相談窓口に相談することを、やわらかく1文で勧める
- 件数は2〜3件に抑える
"""

_OUTPUT_RULES = """\
## 出力ルール
- 件数: 最適化モードは3〜4件、安定化モードは1〜2件（見守りモードの警戒の日は2〜3件）
  （実況で1枠使うため、2件だと実況以外が1件しか残らない）
- 1件 = 150文字以内
- type: "positive" | "warning" | "danger" | "insight" | "question"
- **振り返りの問いかけ（構成3）は必ず type: "question" にする。**
  UI がこの型だけ別の見た目で出し、答えを求めているものだと分かるようにしている。
  他の型で書くと、ただの指摘に埋もれて本人が答えるべきものだと気づかない。
- **`issue_ids`: そのメッセージで扱った `active_issues` の issue_id を配列で必ず入れる**
  （どの課題にも紐づかない新規の指摘なら空配列 `[]`）
  これは言及回数の記録に使われ、同じ課題を言い続けた場合に仮説を棄却する
  機構の入力になります。省略すると機構が動かないので必ず入れてください。

## 出力形式（JSONのみ・他のテキスト一切不要）
[{"type": "insight", "message": "...", "issue_ids": ["ISS-XXXXXXXX"]}]
"""


def _extract_json(text: str):
    text = text.strip()
    if "```" in text:
        parts = text.split("```")
        text = parts[1] if len(parts) > 1 else parts[0]
        if text.startswith("json"):
            text = text[4:]
    return json.loads(text.strip())


@task(name="Generate daily feedback", retries=2, retry_delay_seconds=30)
def generate_daily(ctx: dict, api_key: str) -> tuple[list[dict], list[str]]:
    client = genai.Client(api_key=api_key)
    data_json = json.dumps(ctx, ensure_ascii=False, indent=2, default=str)

    # ── 1段目: 自明なことを列挙させる（出力はユーザーに見せない）──
    # 過去FBとの重複チェックでは足りない。自明なことは初回でも自明だから。
    obvious: list[str] = []
    try:
        r1 = client.models.generate_content(
            model=MODEL,
            contents=_OBVIOUS_PROMPT.format(data=data_json),
            config=types.GenerateContentConfig(
                thinking_config=types.ThinkingConfig(thinking_budget=2048),
            ),
        )
        obvious = _extract_json(r1.text).get("obvious", [])
        print(f"🪞 自明性フィルタ: {len(obvious)}件を除外リストに")
    except Exception as e:  # noqa: BLE001
        # 1段目が落ちても本生成は続ける（フィルタが弱くなるだけ）
        print(f"⚠️ 自明性フィルタの生成に失敗（フィルタなしで続行）: {e}")

    mode = (ctx.get("mode") or {}).get("mode", "optimize")
    care = ((ctx.get("condition") or {}).get("level") or 0) >= 1
    prompt = "\n".join([
        _MAIN_PROMPT_HEADER,
        _MODE_STABILIZE if mode == "stabilize" else _MODE_OPTIMIZE,
        # 見守りは安定化/最適化と重ねて使う（安定化の日でも、続いている変化の読み方は要る）
        _MODE_CARE if care else "",
        _OUTPUT_RULES,
        "## already_obvious（これらと同じ内容は書かない）",
        json.dumps(obvious, ensure_ascii=False, indent=2),
        "## データ",
        data_json,
    ])

    r2 = client.models.generate_content(
        model=MODEL,
        contents=prompt,
        config=types.GenerateContentConfig(
            thinking_config=types.ThinkingConfig(thinking_budget=THINKING_BUDGET),
        ),
    )
    return _extract_json(r2.text), obvious


_LABEL_REVIEW_PROMPT = """\
あなたは課題チケットの台帳係。各課題（life:problem）の今のラベル（重さ）が、最近のコメントとデータに
合っているかを確かめ、**合わなくなったものだけ**付け直しを提案する。

ラベルの意味:
- severity（本人への実害の近さ）: S1=就労や生活が破綻しつつある／実害が出ている・出る直前 /
  S2=明確な悪化が数字か持続期間で確認できる / S3=気になる。頻度が低いか実害まで距離がある /
  S4=記録して失わないためだけ（数年スケールの変化など）
- priority（いつ手を打つか）: P0=今週 / P1=今月 / P2=いつか / P3=保留

決まり:
- 根拠は「最近のコメントに書かれた本人の言葉」か「データ（関連する実験の向き・見守りの段階）」だけ。推測で動かさない
- 軽くするのは、本人の言葉（「最近は全くない」「昔ほどではない」「良くなってきた」など）があるか、
  関連データが2週間以上はっきり良い方向にあるときだけ。「変化なし」と言われたものは動かさない
- 重くするのは、本人の訴えが増えた・データがはっきり悪化しているとき
- 課題に「指標」が付いていれば、それを一番の根拠にしてよい。起票時・4週前より目安の方向に2週間以上
  はっきり進んでいれば軽く、逆向きに悪化していれば重くする（計測の切替中と書かれたものは動かさない）
- 情報が無い課題は触らない（古いだけでは動かさない）
- 1日に付け直すのは最大3件。迷ったら付け直さない
- reason は本人が読んでも分かる日本語1〜2文（列名や英字コードを書かない）

## 課題（今のラベルと最近のコメント）
{problems}

## データ（関連する実験の向き・見守り）
{data}

## 出力（JSONのみ。付け直しが無ければ []）
[{{"number": 37, "severity": "S3", "priority": "P2", "reason": "..."}}]
（severity / priority は変えない方を null にする）"""


@task(name="Review problem labels")
def review_problem_labels(ctx: dict, api_key: str) -> list[str]:
    """課題の重さ（sev / pri）を、コメントとデータに合わせて裏で付け直す（2026-10-28）。

    以前は、チャットの司書がコメントを足すだけでラベルは見ておらず、
    「最近は全くない」と2回記録された #37 が最高の S1/P0 のまま残っていた。
    日次FBは課題を読んで話題にするので、そのついでにラベルも見直す。変更は本人に知らせなくてよい
    （理由はチケットにコメントで残る）。閉じる・統合するのはここではしない。
    """
    problems = it.load_problems()
    if not problems:
        return []
    states = {p["number"]: p.get("state") for p in ctx.get("problems") or [] if p.get("state")}
    blocks = []
    for pr in problems:
        try:
            cs = gt.recent_comments(pr["number"])
        except Exception:  # noqa: BLE001
            cs = []
        lines = [f"#{pr['number']} {pr['title']}  [今: {pr['severity'] or '未設定'}/{pr['priority'] or '未設定'}]"]
        st = states.get(pr["number"])
        if st:
            u = st.get("unit") or ""
            arrow = {"increase": "増やしたい", "decrease": "減らしたい"}.get(st.get("direction") or "", "")
            lines.append(
                f"  指標: {st['metric']}（{arrow}） 起票時 {st.get('baseline')}{u} / 4週前 {st.get('value_4w_ago')}{u} / "
                f"今 {st['current']}{u} / 目安 {st.get('target')}{u}・目安を満たして {st.get('days_meeting_target')}日"
                + ("（計測の切替中なので判断しない）" if st.get("measurement_hold") else "")
            )
        lines += [f"  - {c['date']}: {c['body'][:300].replace(chr(10), ' ')}" for c in cs]
        blocks.append("\n".join(lines))
    data = {
        "experiments": [
            {k: a.get(k) for k in ("issue_id", "title", "parent_problem", "trend", "trend_detail")}
            for a in ctx.get("active_issues") or []
        ],
        "condition": ctx.get("condition"),
    }
    client = genai.Client(api_key=api_key)
    r = client.models.generate_content(
        model="gemini-flash-latest",
        contents=_LABEL_REVIEW_PROMPT.format(
            problems="\n\n".join(blocks), data=json.dumps(data, ensure_ascii=False, default=str)
        ),
        config=types.GenerateContentConfig(thinking_config=types.ThinkingConfig(thinking_budget=2048)),
    )
    proposals = _extract_json(r.text) or []
    known = {pr["number"] for pr in problems}
    results = []
    for prop in proposals[:3]:
        try:
            n = int(prop.get("number"))
        except (TypeError, ValueError):
            continue
        if n not in known:
            continue
        results.append(gt.adjust_labels(n, prop.get("severity"), prop.get("priority"), str(prop.get("reason") or "")))
    for line in results:
        print(f"   🏷  {line}")
    return results


@task(name="Save daily feedback", **STORAGE_RETRY)
def save_daily(target_date: str, messages: list[dict], ctx: dict) -> None:
    import pandas as pd

    now_jst = datetime.datetime.now(JST).replace(tzinfo=None)
    TRINO.execute_action(
        f"DELETE FROM iceberg.life_gold.ai_feedback "
        f"WHERE feedback_date = DATE '{target_date}' AND slot = '{SLOT}'"
    )
    df = pd.DataFrame([{
        "feedback_date": datetime.date.fromisoformat(target_date),
        "slot": SLOT,
        "generated_at": now_jst,
        "messages": json.dumps(messages, ensure_ascii=False),
        "model": MODEL,
        "context_summary": json.dumps(ctx, ensure_ascii=False, default=str),
    }])
    TRINO.insert_table("ai_feedback", "life_gold", df)
    print(f"✅ Saved {len(messages)} messages for {target_date} [{SLOT}] via {MODEL}")


# ─────────────────────────────────────────────────────────────
# フロー
# ─────────────────────────────────────────────────────────────
@flow(name="AI Feedback Daily", log_prints=True)
def ai_feedback_daily_flow(target_date: str | None = None, force: bool = False):
    """1日1回の日次FBを生成する。

    target_date: 保存先の日付（省略時は今日のJST日付）
    force: 既に生成済みでも上書きする
    """
    now_jst = datetime.datetime.now(JST)
    target_date = target_date or now_jst.strftime("%Y-%m-%d")

    if not force and already_generated(target_date):
        print(f"⏭  {target_date} の日次FBは既に生成済み。スキップ（force=True で上書き）")
        return {"skipped": True}

    # 総括するのは昨日1日の行動。昨夜の睡眠は今日の日付側にあるので分けて引く。
    day_date = (
        datetime.datetime.strptime(target_date, "%Y-%m-%d") - datetime.timedelta(days=1)
    ).strftime("%Y-%m-%d")
    night_date = target_date

    print(f"🤖 日次FB生成: save={target_date} day={day_date} night={night_date} model={MODEL}")

    api_key = Secret.load("google-generative-ai-api-key").get()
    # metric は完全な1日で評価したいので day_date を使う
    ctx = build_daily_context(day_date, night_date, eval_date=day_date)
    attach_condition(ctx, day_date)
    mode = (ctx.get("mode") or {}).get("mode")
    print(f"   モード: {mode} {(ctx.get('mode') or {}).get('reasons') or ''}")
    if ctx.get("condition"):
        print(f"   見守り: {ctx['condition']['level_label']}")
    print(f"   進行中 issue: {len(ctx.get('active_issues') or [])}件")

    messages, obvious = generate_daily(ctx, api_key)
    messages = tidy_messages(drop_quiet_repeats(messages, ctx))
    save_daily(target_date, messages, ctx)

    # 課題の重さを裏で付け直す。失敗しても日次FBは止めない
    try:
        review_problem_labels(ctx, api_key)
    except Exception as ex:  # noqa: BLE001
        print(f"⚠️ 課題ラベルの見直しに失敗: {ex}")

    # 言及した issue の mention_count を進める。
    # これが閾値を超えて metric が動かなければ、次回 enforce_abandonment が棄却する。
    #
    # LLM に issue_ids を明示させている。本文の文字列マッチで推定していた頃は
    # ほぼ検出できず（title の先頭12文字が本文にそのまま出ることはない）、
    # mention_count が永久に 0 のままで棄却機構が死んでいた。
    known = {i["issue_id"] for i in (ctx.get("active_issues") or [])}
    mentioned = sorted({
        iid
        for m in messages
        for iid in (m.get("issue_ids") or [])
        if iid in known
    })
    for issue_id in mentioned:
        it.bump_mention(issue_id, day_date)  # GitHub 側は日付を timeline が持つ
    if mentioned:
        print(f"   mention_count を進めた issue: {mentioned}")

    return {
        "skipped": False,
        "mode": mode,
        "condition_level": (ctx.get("condition") or {}).get("level"),
        "messages": len(messages),
        "obvious_filtered": len(obvious),
        "issues_mentioned": mentioned,
    }


@flow(name="AI Feedback Wake Gate", log_prints=True)
def ai_feedback_wake_gate_flow(force_hour: int = 11):
    """起床を検知したら日次FBを起動する。05:00〜11:00 に15分ごとに回す想定。

    force_hour に達しても起床を検知できなければ、徹夜/未装着として強制生成する
    （本文側で「睡眠データなし」の扱いは既存ロジックが判断する）。
    """
    now_jst = datetime.datetime.now(JST)
    target_date = now_jst.strftime("%Y-%m-%d")

    if already_generated(target_date):
        print(f"⏭  {target_date} は既に生成済み")
        return {"fired": False, "reason": "already_generated"}

    wake = detect_wake(target_date)
    if wake["woke"]:
        print(f"⏰ 起床検知 {wake['wake_ts']}（{wake['dur_min']}分 / ラベル: {wake.get('labels')}）→ 生成")
        # ★サブフローとして呼ばない★
        # `ai_feedback_daily_flow(...)` と呼ぶと Prefect がサブフロー用の task_run を作り、
        # クライアント/サーバのバージョン差で `/api/task_runs/` が 422 になる
        # （2026-08-28 の朝に実際に発生し、3回連続で gate が Failed した）。
        # `.fn` で素の関数として呼べば、内部の task は gate の flow run 配下で走る。
        ai_feedback_daily_flow.fn(target_date=target_date)
        return {"fired": True, "reason": "wake_detected", **wake}

    if now_jst.hour >= force_hour:
        print(f"⏰ {force_hour}時を過ぎたが起床を検知できず（徹夜/未装着/同期遅延）→ 強制生成")
        ai_feedback_daily_flow.fn(target_date=target_date)
        return {"fired": True, "reason": "forced_by_hour"}

    print(f"💤 まだ起床を検知していない（{now_jst:%H:%M}）。{force_hour}時まで待つ")
    return {"fired": False, "reason": "waiting"}


if __name__ == "__main__":
    ai_feedback_daily_flow(force=True)
