{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='heartrate_pk',
    table_type='iceberg',
    partitioned_by=['day(timestamp_jst)']
) }}

WITH cutoff AS (
    {% if is_incremental() %}
    SELECT COALESCE(MAX(SUBSTR(CAST(timestamp_jst AS VARCHAR), 1, 10)), '1970-01-01') AS min_dt
    FROM {{ this }}
    {% else %}
    SELECT '1970-01-01' AS min_dt
    {% endif %}
),

base AS (
    SELECT
        f.dt,
        json_extract_scalar(f.raw_json, '$.raw_json') AS real_json
    FROM {{ source('hive_life_bronze', 'fitbit_external') }} f
    CROSS JOIN cutoff c
    -- レガシーは切替日（gh_cutover_date）の前日まで。以降は gh_* から
    WHERE f.dt >= c.min_dt AND f.dt < '{{ var("gh_cutover_date") }}'
),

extracted AS (
    SELECT
        dt,
        CAST(json_extract(real_json, '$.heart["activities-heart-intraday"].dataset') AS ARRAY(JSON)) AS hr_array
    FROM base
),

unnested AS (
    SELECT
        dt,
        json_extract_scalar(h.hr_element, '$.time') AS time_str,
        CAST(json_extract_scalar(h.hr_element, '$.value') AS INTEGER) AS heart_rate
    FROM extracted
    CROSS JOIN UNNEST(hr_array) AS h(hr_element)
),

final_transformed AS (
    SELECT
        to_hex(md5(to_utf8(dt || 'T' || time_str))) AS heartrate_pk,
        CAST(dt || ' ' || time_str AS TIMESTAMP) AS timestamp_jst,
        heart_rate
    FROM unnested
    WHERE time_str IS NOT NULL
),

-- ★2026-11-03: 切替日（gh_cutover_date）以降は Google Health の心拍（1分ごとの rollUp の平均）から★
-- レガシーの intraday も1分刻みの代表値だったので粒度は同じ。値は平均を四捨五入する。
-- 主キーはレガシーと同じ作り方（日付 'T' 時刻）なので、境目で二重にならない。
gh_points AS (
    SELECT
        CAST(from_iso8601_timestamp(json_extract_scalar(p, '$.startTime')) AT TIME ZONE 'Asia/Tokyo' AS TIMESTAMP) AS ts,
        CAST(ROUND(CAST(json_extract_scalar(p, '$.heartRate.beatsPerMinuteAvg') AS DOUBLE)) AS INTEGER) AS heart_rate
    FROM {{ source('hive_life_bronze', 'google_health_external') }} g
    CROSS JOIN cutoff c
    CROSS JOIN UNNEST(CAST(json_extract(json_parse(g.raw_json), '$["rollup:heart-rate"]') AS ARRAY(JSON))) AS t(p)
    WHERE g.dt >= c.min_dt AND g.dt >= '{{ var("gh_cutover_date") }}'
),

gh_transformed AS (
    SELECT
        to_hex(md5(to_utf8(format_datetime(ts, 'yyyy-MM-dd''T''HH:mm:ss')))) AS heartrate_pk,
        CAST(ts AS TIMESTAMP) AS timestamp_jst,
        heart_rate
    FROM gh_points
    WHERE ts IS NOT NULL AND heart_rate IS NOT NULL
)

SELECT * FROM final_transformed
UNION ALL
SELECT * FROM gh_transformed
