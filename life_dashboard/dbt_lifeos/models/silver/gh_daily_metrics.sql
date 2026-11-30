{{ config(materialized='ephemeral') }}

-- Google Health の bronze を「1日1行」にほどいた中間結果（2026-11-03）。
-- レガシー Fitbit Web API の廃止（2026-10-30）に伴い、fitbit_summary / fitbit_recovery の
-- gh_cutover_date 以降の行はここから作る。ephemeral なので呼び出し側の dt 条件がそのまま効く。
--
-- キー名・filter 項目は google_health_exporter/probe_data_types.py で 11/3 に実測確認したもの。
-- dailyRollUp の応答のキー名は 11/3 のバックフィルで実データ確認済み
-- （kcalSum / countSum / gainMillimetersSum / millimetersSum）。

WITH src AS (
    SELECT dt, json_parse(raw_json) AS j
    FROM {{ source('hive_life_bronze', 'google_health_external') }}
    WHERE dt >= '{{ var("gh_cutover_date") }}'
),

-- 歩数: 時計の分だけを使う（README「歩数を HEALTH_CONNECT から取ってはいけない」）。
-- スマホの歩数計（MobileTrack）と HEALTH_CONNECT を除き、端末ごとの合計の最大を採る。
steps_by_device AS (
    SELECT s.dt,
           json_extract_scalar(p, '$.dataSource.device.displayName') AS device,
           SUM(CAST(json_extract_scalar(p, '$.steps.count') AS BIGINT)) AS steps
    FROM src s
    CROSS JOIN UNNEST(CAST(json_extract(s.j, '$.steps') AS ARRAY(JSON))) AS t(p)
    WHERE json_extract_scalar(p, '$.dataSource.platform') = 'FITBIT'
      AND COALESCE(json_extract_scalar(p, '$.dataSource.device.displayName'), 'MobileTrack') <> 'MobileTrack'
    GROUP BY 1, 2
),
steps AS (
    SELECT dt, MAX(steps) AS steps FROM steps_by_device GROUP BY dt
),

-- 睡眠: レガシーの sleep.summary と同じく、その日に終わった全セッション（昼寝を含む）の合計
sleep_sessions AS (
    SELECT s.dt, json_extract(p, '$.sleep.summary') AS sm
    FROM src s
    CROSS JOIN UNNEST(CAST(json_extract(s.j, '$.sleep') AS ARRAY(JSON))) AS t(p)
),
sleep_stage_minutes AS (
    SELECT ss.dt,
           json_extract_scalar(st, '$.type') AS stage,
           CAST(json_extract_scalar(st, '$.minutes') AS INTEGER) AS minutes
    FROM sleep_sessions ss
    CROSS JOIN UNNEST(CAST(json_extract(ss.sm, '$.stagesSummary') AS ARRAY(JSON))) AS t(st)
),
sleep AS (
    SELECT dt,
           SUM(CAST(json_extract_scalar(sm, '$.minutesAsleep') AS INTEGER)) AS total_minutes_asleep,
           SUM(CAST(json_extract_scalar(sm, '$.minutesInSleepPeriod') AS INTEGER)) AS total_time_in_bed
    FROM sleep_sessions GROUP BY dt
),
sleep_stages AS (
    SELECT dt,
           SUM(IF(stage = 'DEEP', minutes, 0)) AS sleep_deep_minutes,
           SUM(IF(stage = 'LIGHT', minutes, 0)) AS sleep_light_minutes,
           SUM(IF(stage = 'REM', minutes, 0)) AS sleep_rem_minutes,
           SUM(IF(stage = 'AWAKE', minutes, 0)) AS sleep_wake_minutes
    FROM sleep_stage_minutes GROUP BY dt
),

-- 座っている時間: 区間の長さの合計
sedentary AS (
    SELECT s.dt,
           SUM(date_diff('minute',
               from_iso8601_timestamp(json_extract_scalar(p, '$.sedentaryPeriod.interval.startTime')),
               from_iso8601_timestamp(json_extract_scalar(p, '$.sedentaryPeriod.interval.endTime')))) AS sedentary_minutes
    FROM src s
    CROSS JOIN UNNEST(CAST(json_extract(s.j, '$["sedentary-period"]') AS ARRAY(JSON))) AS t(p)
    GROUP BY s.dt
),

-- AZM: 1分ごとの区間。値はゾーンに応じた重み付き（脂肪燃焼1・有酸素/ピーク2）
azm AS (
    SELECT s.dt,
           SUM(CAST(json_extract_scalar(p, '$.activeZoneMinutes.activeZoneMinutes') AS INTEGER)) AS azm_total,
           SUM(IF(json_extract_scalar(p, '$.activeZoneMinutes.heartRateZone') = 'FAT_BURN',
                  CAST(json_extract_scalar(p, '$.activeZoneMinutes.activeZoneMinutes') AS INTEGER), 0)) AS azm_fat_burn,
           SUM(IF(json_extract_scalar(p, '$.activeZoneMinutes.heartRateZone') = 'CARDIO',
                  CAST(json_extract_scalar(p, '$.activeZoneMinutes.activeZoneMinutes') AS INTEGER), 0)) AS azm_cardio,
           SUM(IF(json_extract_scalar(p, '$.activeZoneMinutes.heartRateZone') = 'PEAK',
                  CAST(json_extract_scalar(p, '$.activeZoneMinutes.activeZoneMinutes') AS INTEGER), 0)) AS azm_peak
    FROM src s
    CROSS JOIN UNNEST(CAST(json_extract(s.j, '$["active-zone-minutes"]') AS ARRAY(JSON))) AS t(p)
    GROUP BY s.dt
),

-- アクティブ時間（強度別）: dailyRollUp
active_levels AS (
    SELECT s.dt,
           json_extract_scalar(l, '$.activityLevel') AS lvl,
           CAST(json_extract_scalar(l, '$.activeMinutesSum') AS INTEGER) AS mins
    FROM src s
    CROSS JOIN UNNEST(CAST(json_extract(s.j, '$["daily-rollup:active-minutes"][0].activeMinutes.activeMinutesRollupByActivityLevel') AS ARRAY(JSON))) AS t(l)
),
active AS (
    SELECT dt,
           SUM(IF(lvl = 'LIGHT', mins, 0)) AS lightly_active_minutes,
           SUM(IF(lvl = 'MODERATE', mins, 0)) AS fairly_active_minutes,
           SUM(IF(lvl = 'VIGOROUS', mins, 0)) AS very_active_minutes
    FROM active_levels GROUP BY dt
),

scalars AS (
    SELECT
        dt,
        CAST(ROUND(CAST(json_extract_scalar(j, '$["daily-rollup:total-calories"][0].totalCalories.kcalSum') AS DOUBLE)) AS INTEGER) AS calories_out,
        CAST(ROUND(CAST(json_extract_scalar(j, '$["daily-rollup:active-energy-burned"][0].activeEnergyBurned.kcalSum') AS DOUBLE)) AS INTEGER) AS activity_calories,
        CAST(json_extract_scalar(j, '$["daily-rollup:floors"][0].floors.countSum') AS INTEGER) AS floors,
        CAST(json_extract_scalar(j, '$["daily-rollup:altitude"][0].altitude.gainMillimetersSum') AS DOUBLE) / 1000.0 AS elevation,
        CAST(json_extract_scalar(j, '$["daily-resting-heart-rate"][0].dailyRestingHeartRate.beatsPerMinute') AS INTEGER) AS resting_heart_rate,
        CAST(json_extract_scalar(j, '$["daily-heart-rate-variability"][0].dailyHeartRateVariability.averageHeartRateVariabilityMilliseconds') AS DOUBLE) AS hrv_daily_rmssd,
        CAST(json_extract_scalar(j, '$["daily-heart-rate-variability"][0].dailyHeartRateVariability.deepSleepRootMeanSquareOfSuccessiveDifferencesMilliseconds') AS DOUBLE) AS hrv_deep_rmssd,
        CAST(json_extract_scalar(j, '$["daily-respiratory-rate"][0].dailyRespiratoryRate.breathsPerMinute') AS DOUBLE) AS breathing_rate,
        CAST(json_extract_scalar(j, '$["daily-oxygen-saturation"][0].dailyOxygenSaturation.averagePercentage') AS DOUBLE) AS spo2_avg,
        -- レガシーの min / max に相当するものは無く、推定区間の下限・上限で代用する
        CAST(json_extract_scalar(j, '$["daily-oxygen-saturation"][0].dailyOxygenSaturation.lowerBoundPercentage') AS DOUBLE) AS spo2_min,
        CAST(json_extract_scalar(j, '$["daily-oxygen-saturation"][0].dailyOxygenSaturation.upperBoundPercentage') AS DOUBLE) AS spo2_max,
        -- レガシーの nightlyRelative（基準からの相対値）に合わせて、その夜の値 − 基準値
        CAST(json_extract_scalar(j, '$["daily-sleep-temperature-derivations"][0].dailySleepTemperatureDerivations.nightlyTemperatureCelsius') AS DOUBLE)
          - CAST(json_extract_scalar(j, '$["daily-sleep-temperature-derivations"][0].dailySleepTemperatureDerivations.baselineTemperatureCelsius') AS DOUBLE)
          AS skin_temp_relative
    FROM src
)

SELECT
    x.dt,
    st.steps,
    x.calories_out,
    x.activity_calories,
    x.calories_out - x.activity_calories AS calories_bmr,
    x.floors,
    x.elevation,
    sd.sedentary_minutes,
    a.lightly_active_minutes,
    a.fairly_active_minutes,
    a.very_active_minutes,
    sl.total_minutes_asleep,
    sl.total_time_in_bed,
    ss.sleep_deep_minutes,
    ss.sleep_light_minutes,
    ss.sleep_rem_minutes,
    ss.sleep_wake_minutes,
    x.resting_heart_rate,
    x.hrv_daily_rmssd,
    x.hrv_deep_rmssd,
    x.breathing_rate,
    x.spo2_avg,
    x.spo2_min,
    x.spo2_max,
    x.skin_temp_relative,
    z.azm_total,
    z.azm_fat_burn,
    z.azm_cardio,
    z.azm_peak
FROM scalars x
LEFT JOIN steps st ON st.dt = x.dt
LEFT JOIN sedentary sd ON sd.dt = x.dt
LEFT JOIN active a ON a.dt = x.dt
LEFT JOIN sleep sl ON sl.dt = x.dt
LEFT JOIN sleep_stages ss ON ss.dt = x.dt
LEFT JOIN azm z ON z.dt = x.dt
