-- WEATHER SILVER: Clean and validate bronze weather data
-- Reads from: nyc_mobility.nyc_bronze.weather
-- Writes to: nyc_mobility.nyc_silver.weather_clean (MERGE)
-- Converts string columns to proper types, validates ranges, deduplicates.

-- MERGE cleaned weather data into silver table (rounded to 2 decimal places, with weather descriptions)
-- WEATHER SILVER — clean, classify and deduplicate

SET TIME ZONE 'UTC';
USE CATALOG nyc_mobility;
USE SCHEMA nyc_silver;

MERGE INTO nyc_mobility.nyc_silver.weather_clean AS target
USING (
    SELECT
        weather_hour,
        `date`,
        temperature_2m,
        apparent_temperature,
        precipitation_probability,
        rain,
        weather_code,
        weather_description,
        cloud_cover,
        visibility,
        wind_speed_10m,
        wind_gusts_10m,
        `month`,
        ingestion_timestamp,
        source_file_month,
        qc_error_descriptions,
        -- dq_status is a SUMMARY of the array and nothing else. Silver QC has
        -- three checks asserting this CASE holds on the rows in the table; they
        -- are impossible to fail unless this line is wrong, which is the point.
        CASE
            WHEN size(qc_error_descriptions) = 0 THEN 'PASS'
            WHEN exists(qc_error_descriptions, x -> startswith(x, 'FAIL:')) THEN 'FAIL'
            ELSE 'WARN'
        END AS dq_status,
        current_timestamp() AS silver_at
    FROM (
        SELECT
            *,
            array_compact(array(

                -- ---------------------------------------------------------------
                -- FAIL -- one condition. weather_hour is the join key for Gold.
                -- ---------------------------------------------------------------
                CASE
                    WHEN weather_hour IS NULL
                        THEN 'FAIL: date: hour could not be parsed to a timestamp'
                END,

                -- ---------------------------------------------------------------
                -- WARN -- present in the source and did not convert
                --
                -- NULLIF(trim(raw), '') rather than `raw IS NOT NULL`. An empty CSV
                -- cell arrives as '' which is NOT NULL, so the plain test reports the
                -- source's blanks as the pipeline's parse failures -- exactly the
                -- conflation the raw_ columns exist to prevent.
                -- ---------------------------------------------------------------
                CASE
                    WHEN
                        nullif(trim(raw_temperature_2m), '') IS NOT NULL
                        AND temperature_2m IS NULL
                        THEN 'WARN: temperature_2m: value did not parse'
                END,
                CASE
                    WHEN
                        nullif(trim(raw_apparent_temperature), '') IS NOT NULL
                        AND apparent_temperature IS NULL
                        THEN 'WARN: apparent_temperature: value did not parse'
                END,
                CASE
                    WHEN
                        nullif(trim(raw_precipitation_probability), '') IS NOT NULL
                        AND precipitation_probability IS NULL
                        THEN 'WARN: precipitation_probability: value did not parse'
                END,
                CASE
                    WHEN nullif(trim(raw_rain), '') IS NOT NULL AND rain IS NULL
                        THEN 'WARN: rain: value did not parse'
                END,
                CASE
                    WHEN nullif(trim(raw_cloud_cover), '') IS NOT NULL AND cloud_cover IS NULL
                        THEN 'WARN: cloud_cover: value did not parse'
                END,
                CASE
                    WHEN nullif(trim(raw_visibility), '') IS NOT NULL AND visibility IS NULL
                        THEN 'WARN: visibility: value did not parse'
                END,
                CASE
                    WHEN nullif(trim(raw_wind_speed_10m), '') IS NOT NULL AND wind_speed_10m IS NULL
                        THEN 'WARN: wind_speed_10m: value did not parse'
                END,
                CASE
                    WHEN nullif(trim(raw_wind_gusts_10m), '') IS NOT NULL AND wind_gusts_10m IS NULL
                        THEN 'WARN: wind_gusts_10m: value did not parse'
                END,
                CASE
                    WHEN nullif(trim(raw_weather_code), '') IS NOT NULL AND weather_code IS NULL
                        THEN 'WARN: weather_code: value did not parse'
                END,

                -- ---------------------------------------------------------------
                -- WARN -- converted, but outside a plausible range
                -- ---------------------------------------------------------------
                CASE
                    WHEN
                        temperature_2m IS NOT NULL
                        AND temperature_2m NOT BETWEEN -40.0 AND 130.0
                        THEN 'WARN: temperature_2m: outside a plausible range'
                END,
                CASE
                    WHEN rain IS NOT NULL AND rain < 0.0
                        THEN 'WARN: rain: negative rainfall'
                END,
                CASE
                    WHEN cloud_cover IS NOT NULL AND cloud_cover NOT BETWEEN 0.0 AND 100.0
                        THEN 'WARN: cloud_cover: outside 0 to 100'
                END,
                CASE
                    WHEN
                        precipitation_probability IS NOT NULL
                        AND precipitation_probability NOT BETWEEN 0.0 AND 100.0
                        THEN 'WARN: precipitation_probability: outside 0 to 100'
                END,
                CASE
                    WHEN visibility IS NOT NULL AND visibility < 0.0
                        THEN 'WARN: visibility: negative distance'
                END,
                CASE
                    WHEN wind_speed_10m IS NOT NULL AND wind_speed_10m < 0.0
                        THEN 'WARN: wind_speed_10m: negative speed'
                END,

                -- A gust is by definition a peak of the wind, so it cannot sit below
                -- the sustained speed. The two are measured over different intervals
                -- and rounded independently, which is where the handful of violations
                -- comes from -- Bronze sees 3 to 7 an hour-set. A column swap would
                -- show up as tens of percent instead.
                CASE
                    WHEN
                        wind_gusts_10m IS NOT NULL AND wind_speed_10m IS NOT NULL
                        AND wind_gusts_10m < wind_speed_10m
                        THEN 'WARN: wind_gusts_10m: gust is below the sustained wind speed'
                END,

                -- A code that parsed but is not in the WMO 4677 set the CASE knows
                -- about. The description silently becomes 'Unknown', so without this
                -- the only evidence is a string nobody queries.
                CASE
                    WHEN weather_code IS NOT NULL AND weather_description = 'Unknown'
                        THEN 'WARN: weather_code: code is not a known WMO 4677 value'
                END,

                -- The month column disagreeing with the timestamp. Accepts YYYY-MM,
                -- M or MM, because the source convention is undocumented.
                CASE
                    WHEN
                        weather_hour IS NOT NULL AND nullif(trim(`month`), '') IS NOT NULL
                        AND trim(`month`) <> date_format(weather_hour, 'yyyy-MM')
                        AND coalesce(try_cast(trim(`month`) AS INT), -1) <> month(weather_hour)
                        THEN 'WARN: month: does not agree with the parsed hour'
                END,

                -- The loader writing the parameter name rather than its value,
                -- recorded per row rather than only in the run log.
                CASE
                    WHEN source_file_month IS NULL OR source_file_month LIKE '%{%'
                        THEN 'WARN: source_file_month: placeholder rather than a filename'
                END

            )) AS qc_error_descriptions
        FROM (
            SELECT
                -- The typed hour. try_cast so a malformed string becomes NULL and is
                -- classified rather than killing the statement. 
                try_cast(`date` AS TIMESTAMP) AS weather_hour,
                `date`,
                round(try_cast(temperature_2m AS DOUBLE), 2) AS temperature_2m,
                round(try_cast(apparent_temperature AS DOUBLE), 2) AS apparent_temperature,
                round(try_cast(precipitation_probability AS DOUBLE), 2) AS precipitation_probability,
                round(try_cast(rain AS DOUBLE), 2) AS rain,

                -- Parsed as DOUBLE first, then narrowed. try_cast('3.0' AS INT) is
                -- NULL, so a CSV that writes a code as 3.0 would report 100 percent
                -- unparseable when the data is fine and the cast is wrong.
                cast(try_cast(weather_code AS DOUBLE) AS INT) AS weather_code,
                round(try_cast(cloud_cover AS DOUBLE), 2) AS cloud_cover,
                round(try_cast(visibility AS DOUBLE), 2) AS visibility,
                round(try_cast(wind_speed_10m AS DOUBLE), 2) AS wind_speed_10m,
                round(try_cast(wind_gusts_10m AS DOUBLE), 2) AS wind_gusts_10m,
                `month`,
                ingestion_timestamp,
                source_file_month,

                -- Open-Meteo WMO 4677. Unchanged.
                CASE cast(try_cast(weather_code AS DOUBLE) AS INT)
                    WHEN 0 THEN 'Clear sky'
                    WHEN 1 THEN 'Mainly clear'
                    WHEN 2 THEN 'Partly cloudy'
                    WHEN 3 THEN 'Overcast'
                    WHEN 45 THEN 'Fog'
                    WHEN 48 THEN 'Depositing rime fog'
                    WHEN 51 THEN 'Light drizzle'
                    WHEN 53 THEN 'Moderate drizzle'
                    WHEN 55 THEN 'Dense drizzle'
                    WHEN 56 THEN 'Light freezing drizzle'
                    WHEN 57 THEN 'Dense freezing drizzle'
                    WHEN 61 THEN 'Slight rain'
                    WHEN 63 THEN 'Moderate rain'
                    WHEN 65 THEN 'Heavy rain'
                    WHEN 66 THEN 'Light freezing rain'
                    WHEN 67 THEN 'Heavy freezing rain'
                    WHEN 71 THEN 'Slight snowfall'
                    WHEN 73 THEN 'Moderate snowfall'
                    WHEN 75 THEN 'Heavy snowfall'
                    WHEN 77 THEN 'Snow grains'
                    WHEN 80 THEN 'Slight rain showers'
                    WHEN 81 THEN 'Moderate rain showers'
                    WHEN 82 THEN 'Violent rain showers'
                    WHEN 85 THEN 'Slight snow showers'
                    WHEN 86 THEN 'Heavy snow showers'
                    WHEN 95 THEN 'Thunderstorm'
                    WHEN 96 THEN 'Thunderstorm with slight hail'
                    WHEN 99 THEN 'Thunderstorm with heavy hail'
                    ELSE 'Unknown'
                END AS weather_description,
                -- Raw values kept alongside the typed ones, so a parse failure can be
                -- told apart from a value the source never sent. Without these, NULL
                -- means both things and the WARN rules cannot distinguish them.
                temperature_2m AS raw_temperature_2m,
                apparent_temperature AS raw_apparent_temperature,
                precipitation_probability AS raw_precipitation_probability,
                rain AS raw_rain,
                cloud_cover AS raw_cloud_cover,
                visibility AS raw_visibility,
                wind_speed_10m AS raw_wind_speed_10m,
                wind_gusts_10m AS raw_wind_gusts_10m,
                weather_code AS raw_weather_code
            FROM nyc_mobility.nyc_bronze.weather
        ) AS cleaned_data

        -- Deduplicate on the PARSED hour, falling back to the raw text when it
        -- did not parse -- otherwise every unparseable row shares a NULL key and
        -- they collapse into one.
        QUALIFY row_number() OVER (
            PARTITION BY coalesce(cast(weather_hour AS STRING), `date`)
            ORDER BY ingestion_timestamp DESC, `date` ASC
        ) = 1
    ) AS audited
) AS source
-- Keyed on the parsed hour, with `date` secondary so that unparseable rows,
-- whose hour is NULL, do not all match each other -- <=> treats NULL as equal
-- to NULL, which would collapse them on the hour alone.
    ON
        target.weather_hour <=> source.weather_hour
        AND target.`date` <=> source.`date`
WHEN MATCHED THEN
    UPDATE SET *
WHEN NOT MATCHED THEN
    INSERT *;


-- ## Views — what Gold reads
--
-- Same pattern as green_taxi_clean. Nothing is deleted; the quarantine view
-- is a filter, so every excluded hour keeps its reasons.
CREATE OR REPLACE VIEW nyc_mobility.nyc_silver.vw_weather_valid
COMMENT 'Weather hours usable downstream: clean and flagged-but-interpretable. What Gold reads.'
AS
SELECT *
FROM nyc_mobility.nyc_silver.weather_clean
WHERE dq_status IN ('PASS', 'WARN');

CREATE OR REPLACE VIEW nyc_mobility.nyc_silver.vw_weather_quarantined
COMMENT 'Weather hours excluded from Gold, with the reasons.'
AS
SELECT
    *,
    filter(qc_error_descriptions, x -> startswith(x, 'FAIL:')) AS fail_reasons
FROM nyc_mobility.nyc_silver.weather_clean
WHERE dq_status = 'FAIL';

-- Rows in neither view. Expect zero. If this returns rows, the CASE above did
-- not run on them -- a code fault, not a data fault, which is why
-- dq_status_populated blocks the pipeline.
CREATE OR REPLACE VIEW nyc_mobility.nyc_silver.vw_weather_unclassified
COMMENT 'Weather hours with a null or unrecognised dq_status. Always empty when the pipeline is correct.'
AS
SELECT *
FROM nyc_mobility.nyc_silver.weather_clean
WHERE
    dq_status IS NULL
    OR dq_status NOT IN ('PASS', 'WARN', 'FAIL');
