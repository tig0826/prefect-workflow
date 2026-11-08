{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='log_id',
    table_type='iceberg'
) }}

-- Google Health の運動の記録が、どこから来たか（2026-11-08）。
--
-- 同じ散歩が、出どころ違いで2〜3件入ってくる（11/3〜6 の実測）:
--   FITBIT          … ウォッチ（Pixel Watch）。カロリーあり
--   HEALTH_CONNECT  … スマホの Google Fit。歩数・距離はウォッチと近い
--   GOOGLE_WEB_API  … 上と同じ時刻・同じ長さの複製で、歩数が2〜3倍（14分で3,558歩など）。信用しない
-- fitbit_activity（silver）は列を増やせない（incremental の merge は新しい列を足さない）ので、
-- 出どころは別の表に持ち、int_fitbit_activity_dedup で突き合わせる。
-- log_id の作り方は fitbit_activity の gh_unnested と同じにすること。

{% set reprocess_days = var('reprocess_days', 14) %}

WITH cutoff AS (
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

raw AS (
    SELECT g.dt, p
    FROM {{ source('hive_life_bronze', 'google_health_external') }} g
    CROSS JOIN cutoff c
    CROSS JOIN UNNEST(CAST(json_extract(json_parse(g.raw_json), '$.exercise') AS ARRAY(JSON))) AS t(p)
    WHERE g.dt >= c.min_dt AND g.dt >= '{{ var("gh_cutover_date") }}'
      AND json_extract_scalar(p, '$.name') IS NOT NULL
)

SELECT
    from_big_endian_64(xxhash64(to_utf8(json_extract_scalar(p, '$.name')))) AS log_id,
    MAX(dt) AS dt,
    MAX(json_extract_scalar(p, '$.dataSource.platform')) AS platform,
    MAX(json_extract_scalar(p, '$.dataSource.recordingMethod')) AS recording_method
FROM raw
GROUP BY 1
