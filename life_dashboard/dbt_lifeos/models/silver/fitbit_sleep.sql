{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='log_id',
    table_type='iceberg',
    format='parquet'
) }}

{% set reprocess_days = var('reprocess_days', 14) %}

WITH raw_fitbit AS (
    SELECT
        dt,
        json_extract_scalar(raw_json, '$.raw_json') AS real_json
    FROM {{ source('hive_life_bronze', 'fitbit_external') }}
    WHERE dt < '{{ var("gh_cutover_date") }}'
    {% if is_incremental() %}
    -- MAX(dt) 起点だと、遅れて届いた睡眠ログや一時的に取得失敗した日を
    -- 取り込めないまま確定してしまう。直近 N 日を読み直す。
    -- (fitbit_summary.sql の同じコメント参照)
    AND dt >= (
        SELECT CAST(date_add('day', -{{ reprocess_days }}, CAST(MAX(dt) AS DATE)) AS VARCHAR)
        FROM {{ this }}
    )
    {% endif %}
),

extracted AS (
    SELECT
        dt,
        CAST(json_extract(real_json, '$.sleep.sleep') AS ARRAY(JSON)) AS sleep_array
    FROM raw_fitbit
),

unnested AS (
    SELECT
        dt,
        CAST(json_extract_scalar(s.sleep_element, '$.logId') AS BIGINT) AS log_id,
        CAST(json_extract_scalar(s.sleep_element, '$.isMainSleep') AS BOOLEAN) AS is_main_sleep,
        CAST(REPLACE(json_extract_scalar(s.sleep_element, '$.startTime'), 'T', ' ') AS TIMESTAMP) AS start_time_jst,
        CAST(REPLACE(json_extract_scalar(s.sleep_element, '$.endTime'), 'T', ' ') AS TIMESTAMP) AS end_time_jst,
        CAST(json_extract_scalar(s.sleep_element, '$.duration') AS BIGINT) / 1000 AS duration_sec,
        CAST(json_extract_scalar(s.sleep_element, '$.minutesAsleep') AS INTEGER) AS minutes_asleep,
        CAST(json_extract_scalar(s.sleep_element, '$.efficiency') AS INTEGER) AS efficiency
    FROM extracted
    CROSS JOIN UNNEST(sleep_array) AS s(sleep_element)
),

-- ★2026-11-03: 切替日（gh_cutover_date）以降は Google Health の睡眠セッションから作る★
-- ・log_id は Google Health のデータ点の名前から作る（レガシーの logId とは別の番号体系。
--   xxhash64 なので衝突の心配は実質ない）
-- ・主睡眠／昼寝は metadata.mainSleep で判定する（昼寝には nap: true が付く）
-- ・Google Health は夜中の短い覚醒をはさんだ睡眠を1セッションにまとめることがあり、
--   レガシーで「主睡眠＋朝の昼寝」に分かれていたものが1本になる日がある
-- 再処理の起点は CTE にして結合で持ち込む（WHERE にサブクエリを置いて UNNEST と組み合わせると
-- Trino が decorrelate できずに落ちることがある。fitbit_sleep_stages.sql 参照）
gh_cutoff AS (
    {% if is_incremental() %}
    SELECT COALESCE(
        CAST(date_add('day', -{{ reprocess_days }}, CAST(MAX(dt) AS DATE)) AS VARCHAR),
        '{{ var("gh_cutover_date") }}'
    ) AS min_dt
    FROM {{ this }}
    {% else %}
    SELECT '{{ var("gh_cutover_date") }}' AS min_dt
    {% endif %}
),

gh_raw AS (
    SELECT g.dt, p
    FROM {{ source('hive_life_bronze', 'google_health_external') }} g
    CROSS JOIN gh_cutoff c
    CROSS JOIN UNNEST(CAST(json_extract(json_parse(g.raw_json), '$.sleep') AS ARRAY(JSON))) AS t(p)
    WHERE g.dt >= '{{ var("gh_cutover_date") }}' AND g.dt >= c.min_dt
),

gh_sessions AS (
    SELECT
        dt,
        from_big_endian_64(xxhash64(to_utf8(json_extract_scalar(p, '$.name')))) AS log_id,
        COALESCE(CAST(json_extract_scalar(p, '$.sleep.metadata.mainSleep') AS BOOLEAN), false) AS is_main_sleep,
        CAST(from_iso8601_timestamp(json_extract_scalar(p, '$.sleep.interval.startTime')) AT TIME ZONE 'Asia/Tokyo' AS TIMESTAMP) AS start_time_jst,
        CAST(from_iso8601_timestamp(json_extract_scalar(p, '$.sleep.interval.endTime')) AT TIME ZONE 'Asia/Tokyo' AS TIMESTAMP) AS end_time_jst,
        CAST(json_extract_scalar(p, '$.sleep.summary.minutesAsleep') AS INTEGER) AS minutes_asleep,
        CAST(json_extract_scalar(p, '$.sleep.summary.minutesInSleepPeriod') AS INTEGER) AS minutes_in_period
    FROM gh_raw
    WHERE json_extract_scalar(p, '$.name') IS NOT NULL
),

gh_unnested AS (
    SELECT
        dt,
        log_id,
        is_main_sleep,
        start_time_jst,
        end_time_jst,
        date_diff('second', start_time_jst, end_time_jst) AS duration_sec,
        minutes_asleep,
        CAST(ROUND(100.0 * minutes_asleep / NULLIF(minutes_in_period, 0)) AS INTEGER) AS efficiency
    FROM gh_sessions
)

SELECT * FROM unnested WHERE log_id IS NOT NULL
UNION ALL
SELECT * FROM gh_unnested WHERE log_id IS NOT NULL
