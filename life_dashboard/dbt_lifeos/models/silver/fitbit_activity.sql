{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='log_id',
    table_type='iceberg'
) }}

{% set reprocess_days = var('reprocess_days', 14) %}

WITH base AS (
    SELECT
        dt,
        json_extract_scalar(raw_json, '$.raw_json') AS real_json
    FROM {{ source('hive_life_bronze', 'fitbit_external') }}
    WHERE dt < '{{ var("gh_cutover_date") }}'
    {% if is_incremental() %}
    -- MAX(dt) 起点だと、遅れて届いた活動ログや一時的に取得失敗した日を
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
        CAST(json_extract(real_json, '$.activities.activities') AS ARRAY(JSON)) AS activity_array
    FROM base
),

unnested AS (
    SELECT
        dt,
        CAST(json_extract_scalar(a.activity_element, '$.logId') AS BIGINT) AS log_id,
        json_extract_scalar(a.activity_element, '$.name') AS activity_name,
        CAST(json_extract_scalar(a.activity_element, '$.startDate') || ' ' || 
             json_extract_scalar(a.activity_element, '$.startTime') || ':00' AS TIMESTAMP) AS start_time_jst,
        CAST(json_extract_scalar(a.activity_element, '$.duration') AS BIGINT) / 1000 AS duration_sec,
        CAST(json_extract_scalar(a.activity_element, '$.steps') AS INTEGER) AS steps,
        CAST(json_extract_scalar(a.activity_element, '$.calories') AS INTEGER) AS calories,
        CAST(json_extract_scalar(a.activity_element, '$.distance') AS DOUBLE) AS distance
    FROM extracted
    CROSS JOIN UNNEST(activity_array) AS a(activity_element)
),

-- ★2026-11-03: 切替日（gh_cutover_date）以降は Google Health の exercise（運動の記録）から★
-- 名前はレガシーにそろえる（下流の int_fitbit_activity が 'walk' を除外しているため）。
-- 距離はレガシーと同じ km。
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
    CROSS JOIN UNNEST(CAST(json_extract(json_parse(g.raw_json), '$.exercise') AS ARRAY(JSON))) AS t(p)
    WHERE g.dt >= c.min_dt AND g.dt >= '{{ var("gh_cutover_date") }}'
      AND json_extract_scalar(p, '$.name') IS NOT NULL
),

gh_unnested AS (
    SELECT
        dt,
        from_big_endian_64(xxhash64(to_utf8(json_extract_scalar(p, '$.name')))) AS log_id,
        CASE json_extract_scalar(p, '$.exercise.exerciseType')
            WHEN 'WALKING' THEN 'Walk'
            WHEN 'RUNNING' THEN 'Run'
            WHEN 'BIKING' THEN 'Bike'
            WHEN 'HIKING' THEN 'Hike'
            WHEN 'SWIMMING' THEN 'Swim'
            ELSE lower(replace(json_extract_scalar(p, '$.exercise.exerciseType'), '_', ' '))
        END AS activity_name,
        CAST(from_iso8601_timestamp(json_extract_scalar(p, '$.exercise.interval.startTime')) AT TIME ZONE 'Asia/Tokyo' AS TIMESTAMP) AS start_time_jst,
        date_diff('second',
            from_iso8601_timestamp(json_extract_scalar(p, '$.exercise.interval.startTime')),
            from_iso8601_timestamp(json_extract_scalar(p, '$.exercise.interval.endTime'))) AS duration_sec,
        CAST(json_extract_scalar(p, '$.exercise.metricsSummary.steps') AS INTEGER) AS steps,
        CAST(ROUND(CAST(json_extract_scalar(p, '$.exercise.metricsSummary.caloriesKcal') AS DOUBLE)) AS INTEGER) AS calories,
        CAST(json_extract_scalar(p, '$.exercise.metricsSummary.distanceMillimeters') AS DOUBLE) / 1000000.0 AS distance
    FROM gh_raw
)

SELECT * FROM unnested WHERE log_id IS NOT NULL
UNION ALL
SELECT * FROM gh_unnested WHERE log_id IS NOT NULL
