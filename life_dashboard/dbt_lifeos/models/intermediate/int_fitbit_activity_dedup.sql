{{ config(materialized='ephemeral') }}

-- 運動の記録（fitbit_activity）の重複をまとめる（2026-11-08）。
--
-- ★なぜ必要か★
-- 同じ散歩が別の log_id で何度も入っている。実測では 2,334件のうち、
-- （開始時刻, 種類）の組み合わせは 417通りしか無かった。
--   ・完全な重複: 10/30 13:30 の散歩（22分・1,707歩）が3件
--   ・入れ子の重複: 10/30 18:30〜19:06（36分）の中に 18:30〜18:58 と 18:49〜19:04 が別記録で入っている
-- これを足し算していたので、mrt_fitness_daily_summary の運動ログの歩数が
-- その日の歩数より多くなっていた（11/6: 散歩 12,122歩 / 1日 7,608歩）。
--
--   ・出どころ違いの重複（11/3 以降）: ウォッチ・スマホ・GOOGLE_WEB_API の3件。最後のものは歩数が2〜3倍
--     （gh_exercise_source の説明参照）
--
-- ★まとめ方★
-- 同じ種類で時間が重なる記録を1つのかたまりにし、代表を1件選ぶ:
--   GOOGLE_WEB_API 以外を優先 → その中でいちばん長い記録
-- 歩数・距離は代表の値をそのまま使う（最大値を取ると GOOGLE_WEB_API の水増しを拾う）。
-- カロリーは代表が 0・空なら、かたまりの中の信用できる記録の最大値で補う（ウォッチの記録にだけ付いていることがある）。
-- 足し算はしない（重なっている時間を二重に数えることになる）。
-- silver（fitbit_activity）は元の記録をそのまま残す。消さない。

WITH base AS (
    SELECT
        *,
        lower(activity_name) AS act,
        start_time_jst + duration_sec * INTERVAL '1' SECOND AS end_time_jst
    FROM {{ ref('fitbit_activity') }}
    WHERE start_time_jst IS NOT NULL
),

with_source AS (
    SELECT
        b.*,
        -- 0: 信用できる（ウォッチ・スマホ・切替前の Fitbit）/ 1: 歩数が水増しされている複製
        CASE WHEN s.platform = 'GOOGLE_WEB_API' THEN 1 ELSE 0 END AS source_rank
    FROM base b
    LEFT JOIN {{ ref('gh_exercise_source') }} s ON s.log_id = b.log_id
),

ordered AS (
    SELECT
        *,
        -- 自分より前に始まった記録の終わりのうち、いちばん遅いもの
        MAX(end_time_jst) OVER (
            PARTITION BY act ORDER BY start_time_jst, log_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ) AS prev_max_end
    FROM with_source
),

islands AS (
    SELECT
        *,
        -- 前の記録と重ならなければ新しいかたまり
        SUM(CASE WHEN prev_max_end IS NULL OR start_time_jst >= prev_max_end THEN 1 ELSE 0 END) OVER (
            PARTITION BY act ORDER BY start_time_jst, log_id
            ROWS UNBOUNDED PRECEDING
        ) AS grp
    FROM ordered
),

ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY act, grp
            ORDER BY source_rank, duration_sec DESC, COALESCE(calories, 0) DESC, log_id
        ) AS rn,
        MAX(CASE WHEN source_rank = 0 THEN calories END) OVER (PARTITION BY act, grp) AS grp_calories,
        COUNT(*) OVER (PARTITION BY act, grp) AS n_records
    FROM islands
)

SELECT
    dt,
    log_id,
    activity_name,
    start_time_jst,
    duration_sec,
    -- GOOGLE_WEB_API の記録しか無いかたまりは、時間は使うが歩数は信用しない（不明にする）。
    -- 11/15: 28分で6,379歩（1日の歩数 2,534歩より多い）
    CASE WHEN source_rank = 1 THEN NULL ELSE steps END AS steps,
    COALESCE(NULLIF(calories, 0), grp_calories, calories) AS calories,
    distance,
    n_records
FROM ranked
WHERE rn = 1
