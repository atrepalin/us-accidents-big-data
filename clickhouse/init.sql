CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS storage;
CREATE DATABASE IF NOT EXISTS data_marts;


CREATE TABLE IF NOT EXISTS staging.accidents_queue
(
	`ID` Nullable(String),
	`Source` Nullable(String),
	`Severity` Nullable(String),
	`Start_Time` Nullable(String),
	`End_Time` Nullable(String),
	`Start_Lat` Nullable(String),
	`Start_Lng` Nullable(String),
	`End_Lat` Nullable(String),
	`End_Lng` Nullable(String),
	`Distance(mi)` Nullable(String),
	`Description` Nullable(String),
	`Street` Nullable(String),
	`City` Nullable(String),
	`County` Nullable(String),
	`State` Nullable(String),
	`Zipcode` Nullable(String),
	`Country` Nullable(String),
	`Timezone` Nullable(String),
	`Airport_Code` Nullable(String),
	`Weather_Timestamp` Nullable(String),
	`Temperature(F)` Nullable(String),
	`Wind_Chill(F)` Nullable(String),
	`Humidity(%)` Nullable(String),
	`Pressure(in)` Nullable(String),
	`Visibility(mi)` Nullable(String),
	`Wind_Direction` Nullable(String),
	`Wind_Speed(mph)` Nullable(String),
	`Precipitation(in)` Nullable(String),
	`Weather_Condition` Nullable(String),
	`Amenity` Nullable(String),
	`Bump` Nullable(String),
	`Crossing` Nullable(String),
	`Give_Way` Nullable(String),
	`Junction` Nullable(String),
	`No_Exit` Nullable(String),
	`Railway` Nullable(String),
	`Roundabout` Nullable(String),
	`Station` Nullable(String),
	`Stop` Nullable(String),
	`Traffic_Calming` Nullable(String),
	`Traffic_Signal` Nullable(String),
	`Turning_Loop` Nullable(String),
	`Sunrise_Sunset` Nullable(String),
	`Civil_Twilight` Nullable(String),
	`Nautical_Twilight` Nullable(String),
	`Astronomical_Twilight` Nullable(String)
)
ENGINE = Kafka
SETTINGS 
	kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'data_stream',
    kafka_group_name = 'clickhouse_kafka_group',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 3,
    kafka_handle_error_mode = 'stream',
  	kafka_flush_interval_ms = 10000,
    kafka_max_block_size = 10000;


CREATE TABLE IF NOT EXISTS staging.accidents_raw
(
	id Nullable(String),
	source Nullable(String),
	severity Nullable(String),
	start_time Nullable(String),
	end_time Nullable(String),
	start_lat Nullable(String),
	start_lng Nullable(String),
	end_lat Nullable(String),
	end_lng Nullable(String),
	distance Nullable(String),
	description Nullable(String),
	street Nullable(String),
	city Nullable(String),
	county Nullable(String),
	state Nullable(String),
	zipcode Nullable(String),
	country Nullable(String),
	timezone Nullable(String),
	airport_code Nullable(String),
	weather_timestamp Nullable(String),
	temperature Nullable(String),
	wind_chill Nullable(String),
	humidity Nullable(String),
	pressure Nullable(String),
	visibility Nullable(String),
	wind_direction Nullable(String),
	wind_speed Nullable(String),
	precipitation Nullable(String),
	weather_condition Nullable(String),
	amenity Nullable(String),
	bump Nullable(String),
	crossing Nullable(String),
	give_way Nullable(String),
	junction Nullable(String),
	no_exit Nullable(String),
	railway Nullable(String),
	roundabout Nullable(String),
	station Nullable(String),
	stop Nullable(String),
	traffic_calming Nullable(String),
	traffic_signal Nullable(String),
	turning_loop Nullable(String),
	sunrise_sunset Nullable(String),
	civil_twilight Nullable(String),
	nautical_twilight Nullable(String),
	astronomical_twilight Nullable(String),
	_message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
	record_inserted_at DateTime64(3, 'Europe/Moscow'),
	_topic String,
	_partition UInt64,
	_offset UInt64,
	_error Nullable(String),
	_raw_message Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;


CREATE MATERIALIZED VIEW IF NOT EXISTS staging.mv_accidents_kafka TO staging.accidents_raw
(
	id Nullable(String),
	source Nullable(String),
	severity Nullable(String),
	start_time Nullable(String),
	end_time Nullable(String),
	start_lat Nullable(String),
	start_lng Nullable(String),
	end_lat Nullable(String),
	end_lng Nullable(String),
	distance Nullable(String),
	description Nullable(String),
	street Nullable(String),
	city Nullable(String),
	county Nullable(String),
	state Nullable(String),
	zipcode Nullable(String),
	country Nullable(String),
	timezone Nullable(String),
	airport_code Nullable(String),
	weather_timestamp Nullable(String),
	temperature Nullable(String),
	wind_chill Nullable(String),
	humidity Nullable(String),
	pressure Nullable(String),
	visibility Nullable(String),
	wind_direction Nullable(String),
	wind_speed Nullable(String),
	precipitation Nullable(String),
	weather_condition Nullable(String),
	amenity Nullable(String),
	bump Nullable(String),
	crossing Nullable(String),
	give_way Nullable(String),
	junction Nullable(String),
	no_exit Nullable(String),
	railway Nullable(String),
	roundabout Nullable(String),
	station Nullable(String),
	stop Nullable(String),
	traffic_calming Nullable(String),
	traffic_signal Nullable(String),
	turning_loop Nullable(String),
	sunrise_sunset Nullable(String),
	civil_twilight Nullable(String),
	nautical_twilight Nullable(String),
	astronomical_twilight Nullable(String),
	_message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
	record_inserted_at DateTime64(3, 'Europe/Moscow'),
	_topic String,
	_partition UInt64,
	_offset UInt64,
	_error Nullable(String),
	_raw_message Nullable(String)
)
AS 
SELECT
    `ID` AS id,
    `Source` AS source,
    `Severity` AS severity,
    `Start_Time` AS start_time,
    `End_Time` AS end_time,
    `Start_Lat` AS start_lat,
    `Start_Lng` AS start_lng,
    `End_Lat` AS end_lat,
    `End_Lng` AS end_lng,
    `Distance(mi)` AS distance,
    `Description` AS description,
    `Street` AS street,
    `City` AS city,
    `County` AS county,
    `State` AS state,
    `Zipcode` AS zipcode,
    `Country` AS country,
    `Timezone` AS timezone,
    `Airport_Code` AS airport_code,
    `Weather_Timestamp` AS weather_timestamp,
    `Temperature(F)` AS temperature,
    `Wind_Chill(F)` AS wind_chill,
    `Humidity(%)` AS humidity,
    `Pressure(in)` AS pressure,
    `Visibility(mi)` AS visibility,
    `Wind_Direction` AS wind_direction,
    `Wind_Speed(mph)` AS wind_speed,
    `Precipitation(in)` AS precipitation,
    `Weather_Condition` AS weather_condition,
    `Amenity` AS amenity,
    `Bump` AS bump,
    `Crossing` AS crossing,
    `Give_Way` AS give_way,
    `Junction` AS junction,
    `No_Exit` AS no_exit,
    `Railway` AS railway,
    `Roundabout` AS roundabout,
    `Station` AS station,
    `Stop` AS stop,
    `Traffic_Calming` AS traffic_calming,
    `Traffic_Signal` AS traffic_signal,
    `Turning_Loop` AS turning_loop,
    `Sunrise_Sunset` AS sunrise_sunset,
    `Civil_Twilight` AS civil_twilight,
    `Nautical_Twilight` AS nautical_twilight,
    `Astronomical_Twilight` AS astronomical_twilight,
	_timestamp_ms AS _message_timestamp,
    now64(3, 'Europe/Moscow') AS record_inserted_at,
    _topic,
    _partition,
    _offset,
    _error,
    _raw_message
FROM staging.accidents_queue;


CREATE VIEW IF NOT EXISTS staging.accidents_valid_view
(
    id UInt64,
    source Enum8(
        'MapQuest' = 1,
        'Bing' = 2,
        'Anonymized' = 3
    ),
    severity Enum8(
        'Low' = 1,
        'Moderate' = 2,
        'High' = 3,
        'Very High' = 4
    ),
    start_time DateTime64(3, 'Europe/Moscow'),
    end_time DateTime64(3, 'Europe/Moscow'),
    start_lat Float64,
    start_lng Float64,
    end_lat Nullable(Float64),
    end_lng Nullable(Float64),
    distance Decimal(10, 2),
    description Nullable(String),
    street Nullable(String),
    city Nullable(String),
    county Nullable(String),
    state LowCardinality(String),
    zipcode Nullable(String),
    country LowCardinality(String),
    timezone LowCardinality(String),
    airport_code Nullable(String),
    weather_timestamp DateTime64(3, 'Europe/Moscow'),
    temperature Float64,
    wind_chill Nullable(Float64),
    humidity Nullable(Float64),
    pressure Nullable(Float64),
    visibility Float64,
    wind_direction LowCardinality(String),
    wind_speed Nullable(Float64),
    precipitation Nullable(Float64),
    weather_condition LowCardinality(String),
    amenity UInt8,
    bump UInt8,
    crossing UInt8,
    give_way UInt8,
    junction UInt8,
    no_exit UInt8,
    railway UInt8,
    roundabout UInt8,
    station UInt8,
    stop UInt8,
    traffic_calming UInt8,
    traffic_signal UInt8,
    turning_loop UInt8,
    sunrise_sunset LowCardinality(String),
    civil_twilight LowCardinality(String),
    nautical_twilight LowCardinality(String),
    astronomical_twilight LowCardinality(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow')
)
AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,

    q0 AS
    (
        SELECT *
        FROM staging.accidents_raw
        WHERE record_inserted_at > inserted_start
          AND record_inserted_at <= inserted_end
    )

SELECT
    toInt64OrNull(extract(raw.id, '-(\\d+)$')) as id,

    multiIf(
        raw.source = 'Source1', 'MapQuest',
        raw.source = 'Source2', 'Bing',
        raw.source = 'Source3', 'Anonymized',
        ''
    ) AS source,

    multiIf(
        raw.severity = '1', 'Low',
        raw.severity = '2', 'Moderate',
        raw.severity = '3', 'High',
        raw.severity = '4', 'Very High',
        ''
    ) AS severity,

    toDateTime64(raw.start_time, 3, 'Europe/Moscow') AS start_time,
    toDateTime64(raw.end_time, 3, 'Europe/Moscow') AS end_time,

    toFloat64(raw.start_lat) AS start_lat,
    toFloat64(raw.start_lng) AS start_lng,

    toFloat64OrNull(raw.end_lat) AS end_lat,
    toFloat64OrNull(raw.end_lng) AS end_lng,

    toDecimal64(raw.distance, 2) AS distance,

    raw.description,
    raw.street,
    raw.city,
    raw.county,
    raw.state,
    raw.zipcode,
    raw.country,
    raw.timezone,
    raw.airport_code,

    toDateTime64(raw.weather_timestamp, 3, 'Europe/Moscow') AS weather_timestamp,

    toFloat64(raw.temperature) AS temperature,
    toFloat64OrNull(raw.wind_chill) AS wind_chill,
    toFloat64OrNull(raw.humidity) AS humidity,

    toFloat64OrNull(raw.pressure) AS pressure,
    toFloat64(raw.visibility) AS visibility,

    raw.wind_direction,

    toFloat64OrNull(raw.wind_speed) AS wind_speed,
    toFloat64OrNull(raw.precipitation) AS precipitation,

    raw.weather_condition,

    toUInt8(if(lowerUTF8(raw.amenity) = 'true', 1, 0)) AS amenity,
    toUInt8(if(lowerUTF8(raw.bump) = 'true', 1, 0)) AS bump,
    toUInt8(if(lowerUTF8(raw.crossing) = 'true', 1, 0)) AS crossing,
    toUInt8(if(lowerUTF8(raw.give_way) = 'true', 1, 0)) AS give_way,
    toUInt8(if(lowerUTF8(raw.junction) = 'true', 1, 0)) AS junction,
    toUInt8(if(lowerUTF8(raw.no_exit) = 'true', 1, 0)) AS no_exit,
    toUInt8(if(lowerUTF8(raw.railway) = 'true', 1, 0)) AS railway,
    toUInt8(if(lowerUTF8(raw.roundabout) = 'true', 1, 0)) AS roundabout,
    toUInt8(if(lowerUTF8(raw.station) = 'true', 1, 0)) AS station,
    toUInt8(if(lowerUTF8(raw.stop) = 'true', 1, 0)) AS stop,
    toUInt8(if(lowerUTF8(raw.traffic_calming) = 'true', 1, 0)) AS traffic_calming,
    toUInt8(if(lowerUTF8(raw.traffic_signal) = 'true', 1, 0)) AS traffic_signal,
    toUInt8(if(lowerUTF8(raw.turning_loop) = 'true', 1, 0)) AS turning_loop,

    raw.sunrise_sunset,
    raw.civil_twilight,
    raw.nautical_twilight,
    raw.astronomical_twilight,

    raw.record_inserted_at AS raw_record_inserted_at,
    now64(3, 'Europe/Moscow') as record_inserted_at

FROM q0 AS raw

WHERE
    ifNull(length(raw._error), 0) = 0

    AND match(raw.id, '^.+-\\d+$')

    AND raw.source IS NOT NULL
    AND raw.source IN ('Source1', 'Source2', 'Source3')

    AND raw.severity IS NOT NULL
    AND raw.severity IN ('1', '2', '3', '4')

    AND toDateTime64OrNull(raw.start_time, 3, 'Europe/Moscow') IS NOT NULL
    AND toDateTime64OrNull(raw.end_time, 3, 'Europe/Moscow') IS NOT NULL
    AND toDateTime64OrNull(raw.end_time, 3, 'Europe/Moscow')
        > toDateTime64OrNull(raw.start_time, 3, 'Europe/Moscow')

    AND toFloat64OrNull(raw.start_lat) IS NOT NULL
    AND toFloat64OrNull(raw.start_lng) IS NOT NULL

    AND toFloat64OrNull(raw.start_lat) BETWEEN -90 AND 90
    AND toFloat64OrNull(raw.start_lng) BETWEEN -180 AND 180

    AND (
        raw.end_lat IS NULL
        OR raw.end_lat = ''
        OR (
            toFloat64OrNull(raw.end_lat) IS NOT NULL
            AND toFloat64OrNull(raw.end_lat) BETWEEN -90 AND 90
        )
    )

    AND (
        raw.end_lng IS NULL
        OR raw.end_lng = ''
        OR (
            toFloat64OrNull(raw.end_lng) IS NOT NULL
            AND toFloat64OrNull(raw.end_lng) BETWEEN -180 AND 180
        )
    )

    AND toDecimal64OrNull(raw.distance, 2) IS NOT NULL
    AND toDecimal64OrNull(raw.distance, 2) >= 0

    AND raw.state IS NOT NULL
    AND raw.state != ''

    AND raw.country IS NOT NULL
    AND raw.country != ''

    AND raw.timezone IS NOT NULL
    AND raw.timezone != ''

    AND toDateTime64OrNull(raw.weather_timestamp, 3, 'Europe/Moscow') IS NOT NULL

    AND toFloat64OrNull(raw.temperature) IS NOT NULL

    AND (
        raw.wind_chill IS NULL
        OR raw.wind_chill = ''
        OR toFloat64OrNull(raw.wind_chill) IS NOT NULL
    )

    AND (
        raw.humidity IS NULL
        OR raw.humidity = ''
        OR (
            toFloat64OrNull(raw.humidity) IS NOT NULL
            AND toFloat64OrNull(raw.humidity) BETWEEN 0 AND 100
        )
    )

    AND (
        raw.pressure IS NULL
        OR raw.pressure = ''
        OR toFloat64OrNull(raw.pressure) IS NOT NULL
    )

    AND (
        raw.wind_speed IS NULL
        OR raw.wind_speed = ''
        OR toFloat64OrNull(raw.wind_speed) IS NOT NULL
    )

    AND (
        raw.precipitation IS NULL
        OR raw.precipitation = ''
        OR toFloat64OrNull(raw.precipitation) IS NOT NULL
    )

    AND toFloat64OrNull(raw.visibility) IS NOT NULL

    AND raw.amenity IS NOT NULL
    AND lowerUTF8(raw.amenity) IN ('true', 'false')

    AND raw.bump IS NOT NULL
    AND lowerUTF8(raw.bump) IN ('true', 'false')

    AND raw.crossing IS NOT NULL
    AND lowerUTF8(raw.crossing) IN ('true', 'false')

    AND raw.give_way IS NOT NULL
    AND lowerUTF8(raw.give_way) IN ('true', 'false')

    AND raw.junction IS NOT NULL
    AND lowerUTF8(raw.junction) IN ('true', 'false')

    AND raw.no_exit IS NOT NULL
    AND lowerUTF8(raw.no_exit) IN ('true', 'false')

    AND raw.railway IS NOT NULL
    AND lowerUTF8(raw.railway) IN ('true', 'false')

    AND raw.roundabout IS NOT NULL
    AND lowerUTF8(raw.roundabout) IN ('true', 'false')

    AND raw.station IS NOT NULL
    AND lowerUTF8(raw.station) IN ('true', 'false')

    AND raw.stop IS NOT NULL
    AND lowerUTF8(raw.stop) IN ('true', 'false')

    AND raw.traffic_calming IS NOT NULL
    AND lowerUTF8(raw.traffic_calming) IN ('true', 'false')

    AND raw.traffic_signal IS NOT NULL
    AND lowerUTF8(raw.traffic_signal) IN ('true', 'false')

    AND raw.turning_loop IS NOT NULL
    AND lowerUTF8(raw.turning_loop) IN ('true', 'false')

    AND raw.sunrise_sunset IS NOT NULL
    AND raw.sunrise_sunset IN ('Day', 'Night')

    AND raw.civil_twilight IS NOT NULL
    AND raw.civil_twilight IN ('Day', 'Night')

    AND raw.nautical_twilight IS NOT NULL
    AND raw.nautical_twilight IN ('Day', 'Night')

    AND raw.astronomical_twilight IS NOT NULL
    AND raw.astronomical_twilight IN ('Day', 'Night');


CREATE VIEW IF NOT EXISTS staging.accidents_errors_view
(
    id Nullable(String),
    source Nullable(String),
    severity Nullable(String),
    start_time Nullable(String),
    end_time Nullable(String),
    start_lat Nullable(String),
    start_lng Nullable(String),
    end_lat Nullable(String),
    end_lng Nullable(String),
    distance Nullable(String),
    description Nullable(String),
    street Nullable(String),
    city Nullable(String),
    county Nullable(String),
    state Nullable(String),
    zipcode Nullable(String),
    country Nullable(String),
    timezone Nullable(String),
    airport_code Nullable(String),
    weather_timestamp Nullable(String),
    temperature Nullable(String),
    wind_chill Nullable(String),
    humidity Nullable(String),
    pressure Nullable(String),
    visibility Nullable(String),
    wind_direction Nullable(String),
    wind_speed Nullable(String),
    precipitation Nullable(String),
    weather_condition Nullable(String),
    amenity Nullable(String),
    bump Nullable(String),
    crossing Nullable(String),
    give_way Nullable(String),
    junction Nullable(String),
    no_exit Nullable(String),
    railway Nullable(String),
    roundabout Nullable(String),
    station Nullable(String),
    stop Nullable(String),
    traffic_calming Nullable(String),
    traffic_signal Nullable(String),
    turning_loop Nullable(String),
    sunrise_sunset Nullable(String),
    civil_twilight Nullable(String),
    nautical_twilight Nullable(String),
    astronomical_twilight Nullable(String),

    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    error_reason String,
    partition UInt64,
    offset UInt64,
    topic String,
    kafka_error Nullable(String),
    raw_message Nullable(String),
    record_inserted_at DateTime64(3, 'Europe/Moscow')
)
AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,

    q0 AS
    (
        SELECT *
        FROM staging.accidents_raw
        WHERE record_inserted_at > inserted_start
          AND record_inserted_at <= inserted_end
    )
SELECT
    id,
    source,
    severity,
    start_time,
    end_time,
    start_lat,
    start_lng,
    end_lat,
    end_lng,
    distance,
    description,
    street,
    city,
    county,
    state,
    zipcode,
    country,
    timezone,
    airport_code,
    weather_timestamp,
    temperature,
    wind_chill,
    humidity,
    pressure,
    visibility,
    wind_direction,
    wind_speed,
    precipitation,
    weather_condition,
    amenity,
    bump,
    crossing,
    give_way,
    junction,
    no_exit,
    railway,
    roundabout,
    station,
    stop,
    traffic_calming,
    traffic_signal,
    turning_loop,
    sunrise_sunset,
    civil_twilight,
    nautical_twilight,
    astronomical_twilight,

    record_inserted_at AS raw_record_inserted_at,
    now64(3, 'Europe/Moscow') as record_inserted_at,

    multiIf(
        ifNull(length(_error), 0) > 0,
            'kafka_json_parse_error',

        NOT match(id, '^.+-\\d+$'),
            'bad_id',

        isNull(source) OR source NOT IN ('Source1', 'Source2', 'Source3'),
            'bad_source',

        isNull(severity) OR severity NOT IN ('1', '2', '3', '4'),
            'bad_severity',

        toDateTime64OrNull(start_time, 3, 'Europe/Moscow') IS NULL,
            'bad_start_time',

        toDateTime64OrNull(end_time, 3, 'Europe/Moscow') IS NULL,
            'bad_end_time',

        toDateTime64OrNull(end_time, 3, 'Europe/Moscow')
            <= toDateTime64OrNull(start_time, 3, 'Europe/Moscow'),
            'end_time_le_start_time',

        toFloat64OrNull(start_lat) IS NULL
            OR toFloat64OrNull(start_lat) NOT BETWEEN -90 AND 90,
            'bad_start_lat',

        toFloat64OrNull(start_lng) IS NULL
            OR toFloat64OrNull(start_lng) NOT BETWEEN -180 AND 180,
            'bad_start_lng',

        end_lat IS NOT NULL AND end_lat != ''
            AND (
                toFloat64OrNull(end_lat) IS NULL
                OR toFloat64OrNull(end_lat) NOT BETWEEN -90 AND 90
            ),
            'bad_end_lat',

        end_lng IS NOT NULL AND end_lng != ''
            AND (
                toFloat64OrNull(end_lng) IS NULL
                OR toFloat64OrNull(end_lng) NOT BETWEEN -180 AND 180
            ),
            'bad_end_lng',

        toDecimal64OrNull(distance, 2) IS NULL
            OR toDecimal64OrNull(distance, 2) < 0,
            'bad_distance',

        isNull(state) OR state = '',
            'bad_state',

        isNull(country) OR country = '',
            'bad_country',

        isNull(timezone) OR timezone = '',
            'bad_timezone',

        toDateTime64OrNull(weather_timestamp, 3, 'Europe/Moscow') IS NULL,
            'bad_weather_timestamp',

        toFloat64OrNull(temperature) IS NULL,
            'bad_temperature',

        wind_chill IS NOT NULL
            AND wind_chill != ''
            AND toFloat64OrNull(wind_chill) IS NULL,
            'bad_wind_chill',

        humidity IS NOT NULL
            AND humidity != ''
            AND (
                toFloat64OrNull(humidity) IS NULL
                OR toFloat64OrNull(humidity) NOT BETWEEN 0 AND 100
            ),
            'bad_humidity',

        pressure IS NOT NULL
            AND pressure != ''
            AND toFloat64OrNull(pressure) IS NULL,
            'bad_pressure',

        toFloat64OrNull(visibility) IS NULL,
            'bad_visibility',

        wind_speed IS NOT NULL
            AND wind_speed != ''
            AND toFloat64OrNull(wind_speed) IS NULL,
            'bad_wind_speed',

        precipitation IS NOT NULL
            AND precipitation != ''
            AND toFloat64OrNull(precipitation) IS NULL,
            'bad_precipitation',

        isNull(amenity) OR lowerUTF8(amenity) NOT IN ('true', 'false'),
            'bad_amenity',

        isNull(bump) OR lowerUTF8(bump) NOT IN ('true', 'false'),
            'bad_bump',

        isNull(crossing) OR lowerUTF8(crossing) NOT IN ('true', 'false'),
            'bad_crossing',

        isNull(give_way) OR lowerUTF8(give_way) NOT IN ('true', 'false'),
            'bad_give_way',

        isNull(junction) OR lowerUTF8(junction) NOT IN ('true', 'false'),
            'bad_junction',

        isNull(no_exit) OR lowerUTF8(no_exit) NOT IN ('true', 'false'),
            'bad_no_exit',

        isNull(railway) OR lowerUTF8(railway) NOT IN ('true', 'false'),
            'bad_railway',

        isNull(roundabout) OR lowerUTF8(roundabout) NOT IN ('true', 'false'),
            'bad_roundabout',

        isNull(station) OR lowerUTF8(station) NOT IN ('true', 'false'),
            'bad_station',

        isNull(stop) OR lowerUTF8(stop) NOT IN ('true', 'false'),
            'bad_stop',

        isNull(traffic_calming) OR lowerUTF8(traffic_calming) NOT IN ('true', 'false'),
            'bad_traffic_calming',

        isNull(traffic_signal) OR lowerUTF8(traffic_signal) NOT IN ('true', 'false'),
            'bad_traffic_signal',

        isNull(turning_loop) OR lowerUTF8(turning_loop) NOT IN ('true', 'false'),
            'bad_turning_loop',

        isNull(sunrise_sunset) OR sunrise_sunset NOT IN ('Day', 'Night'),
            'bad_sunrise_sunset',

        isNull(civil_twilight) OR civil_twilight NOT IN ('Day', 'Night'),
            'bad_civil_twilight',

        isNull(nautical_twilight) OR nautical_twilight NOT IN ('Day', 'Night'),
            'bad_nautical_twilight',

        isNull(astronomical_twilight) OR astronomical_twilight NOT IN ('Day', 'Night'),
            'bad_astronomical_twilight',

        'unknown_error'
    ) AS error_reason,

    _error AS kafka_error,
    _raw_message AS raw_message,
    _topic as topic,
    _partition as partition,
    _offset as offset
FROM q0

WHERE
    ifNull(length(_error), 0) > 0

    OR NOT match(id, '^.+-\\d+$')

    OR isNull(source)
    OR source NOT IN ('Source1', 'Source2', 'Source3')

    OR isNull(severity)
    OR severity NOT IN ('1', '2', '3', '4')

    OR toDateTime64OrNull(start_time, 3, 'Europe/Moscow') IS NULL

    OR toDateTime64OrNull(end_time, 3, 'Europe/Moscow') IS NULL

    OR toDateTime64OrNull(end_time, 3, 'Europe/Moscow')
        <= toDateTime64OrNull(start_time, 3, 'Europe/Moscow')

    OR toFloat64OrNull(start_lat) IS NULL
    OR toFloat64OrNull(start_lat) NOT BETWEEN -90 AND 90

    OR toFloat64OrNull(start_lng) IS NULL
    OR toFloat64OrNull(start_lng) NOT BETWEEN -180 AND 180

    OR (
        end_lat IS NOT NULL
        AND end_lat != ''
        AND (
            toFloat64OrNull(end_lat) IS NULL
            OR toFloat64OrNull(end_lat) NOT BETWEEN -90 AND 90
        )
    )

    OR (
        end_lng IS NOT NULL
        AND end_lng != ''
        AND (
            toFloat64OrNull(end_lng) IS NULL
            OR toFloat64OrNull(end_lng) NOT BETWEEN -180 AND 180
        )
    )

    OR toDecimal64OrNull(distance, 2) IS NULL
    OR toDecimal64OrNull(distance, 2) < 0

    OR isNull(state) OR state = ''
    OR isNull(country) OR country = ''
    OR isNull(timezone) OR timezone = ''

    OR toDateTime64OrNull(weather_timestamp, 3, 'Europe/Moscow') IS NULL
    OR toFloat64OrNull(temperature) IS NULL

    OR (
        wind_chill IS NOT NULL
        AND wind_chill != ''
        AND toFloat64OrNull(wind_chill) IS NULL
    )

    OR (
        humidity IS NOT NULL
        AND humidity != ''
        AND (
            toFloat64OrNull(humidity) IS NULL
            OR toFloat64OrNull(humidity) NOT BETWEEN 0 AND 100
        )
    )

    OR (
        pressure IS NOT NULL
        AND pressure != ''
        AND toFloat64OrNull(pressure) IS NULL
    )

    OR (
        wind_speed IS NOT NULL
        AND wind_speed != ''
        AND toFloat64OrNull(wind_speed) IS NULL
    )

    OR (
        precipitation IS NOT NULL
        AND precipitation != ''
        AND toFloat64OrNull(precipitation) IS NULL
    )

    OR toFloat64OrNull(visibility) IS NULL

    OR isNull(amenity)
    OR lowerUTF8(amenity) NOT IN ('true', 'false')

    OR isNull(bump)
    OR lowerUTF8(bump) NOT IN ('true', 'false')

    OR isNull(crossing)
    OR lowerUTF8(crossing) NOT IN ('true', 'false')

    OR isNull(give_way)
    OR lowerUTF8(give_way) NOT IN ('true', 'false')

    OR isNull(junction)
    OR lowerUTF8(junction) NOT IN ('true', 'false')

    OR isNull(no_exit)
    OR lowerUTF8(no_exit) NOT IN ('true', 'false')

    OR isNull(railway)
    OR lowerUTF8(railway) NOT IN ('true', 'false')

    OR isNull(roundabout)
    OR lowerUTF8(roundabout) NOT IN ('true', 'false')

    OR isNull(station)
    OR lowerUTF8(station) NOT IN ('true', 'false')

    OR isNull(stop)
    OR lowerUTF8(stop) NOT IN ('true', 'false')

    OR isNull(traffic_calming)
    OR lowerUTF8(traffic_calming) NOT IN ('true', 'false')

    OR isNull(traffic_signal)
    OR lowerUTF8(traffic_signal) NOT IN ('true', 'false')

    OR isNull(turning_loop)
    OR lowerUTF8(turning_loop) NOT IN ('true', 'false')

    OR isNull(sunrise_sunset)
    OR sunrise_sunset NOT IN ('Day', 'Night')

    OR isNull(civil_twilight)
    OR civil_twilight NOT IN ('Day', 'Night')

    OR isNull(nautical_twilight)
    OR nautical_twilight NOT IN ('Day', 'Night')

    OR isNull(astronomical_twilight)
    OR astronomical_twilight NOT IN ('Day', 'Night');


CREATE TABLE IF NOT EXISTS staging.accidents_errors
(
    id Nullable(String),
    source Nullable(String),
    severity Nullable(String),
    start_time Nullable(String),
    end_time Nullable(String),
    start_lat Nullable(String),
    start_lng Nullable(String),
    end_lat Nullable(String),
    end_lng Nullable(String),
    distance Nullable(String),
    description Nullable(String),
    street Nullable(String),
    city Nullable(String),
    county Nullable(String),
    state Nullable(String),
    zipcode Nullable(String),
    country Nullable(String),
    timezone Nullable(String),
    airport_code Nullable(String),
    weather_timestamp Nullable(String),
    temperature Nullable(String),
    wind_chill Nullable(String),
    humidity Nullable(String),
    pressure Nullable(String),
    visibility Nullable(String),
    wind_direction Nullable(String),
    wind_speed Nullable(String),
    precipitation Nullable(String),
    weather_condition Nullable(String),
    amenity Nullable(String),
    bump Nullable(String),
    crossing Nullable(String),
    give_way Nullable(String),
    junction Nullable(String),
    no_exit Nullable(String),
    railway Nullable(String),
    roundabout Nullable(String),
    station Nullable(String),
    stop Nullable(String),
    traffic_calming Nullable(String),
    traffic_signal Nullable(String),
    turning_loop Nullable(String),
    sunrise_sunset Nullable(String),
    civil_twilight Nullable(String),
    nautical_twilight Nullable(String),
    astronomical_twilight Nullable(String),

    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    error_reason String,
    partition UInt64,
    offset UInt64,
    topic String,
    kafka_error Nullable(String),
    raw_message Nullable(String),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3),

    INDEX record_inserted_at_minmax record_inserted_at TYPE minmax GRANULARITY 1,
    INDEX raw_record_inserted_at_minmax raw_record_inserted_at TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY record_inserted_at;


CREATE TABLE IF NOT EXISTS storage.accidents_clean
(
    id UInt64,
    source Enum8(
        'MapQuest' = 1,
        'Bing' = 2,
        'Anonymized' = 3
    ),
    severity Enum8(
        'Low' = 1,
        'Moderate' = 2,
        'High' = 3,
        'Very High' = 4
    ),
    start_time DateTime64(3, 'Europe/Moscow'),
    end_time DateTime64(3, 'Europe/Moscow'),
    start_lat Float64,
    start_lng Float64,
    end_lat Nullable(Float64),
    end_lng Nullable(Float64),
    distance Decimal(10, 2),
    description Nullable(String),
    street Nullable(String),
    city Nullable(String),
    county Nullable(String),
    state LowCardinality(String),
    zipcode Nullable(String),
    country LowCardinality(String),
    timezone LowCardinality(String),
    airport_code Nullable(String),
    weather_timestamp DateTime64(3, 'Europe/Moscow'),
    temperature Float64,
    wind_chill Nullable(Float64),
    humidity Nullable(Float64),
    pressure Nullable(Float64),
    visibility Float64,
    wind_direction LowCardinality(String),
    wind_speed Nullable(Float64),
    precipitation Nullable(Float64),
    weather_condition LowCardinality(String),
    amenity UInt8,
    bump UInt8,
    crossing UInt8,
    give_way UInt8,
    junction UInt8,
    no_exit UInt8,
    railway UInt8,
    roundabout UInt8,
    station UInt8,
    stop UInt8,
    traffic_calming UInt8,
    traffic_signal UInt8,
    turning_loop UInt8,
    sunrise_sunset LowCardinality(String),
    civil_twilight LowCardinality(String),
    nautical_twilight LowCardinality(String),
    astronomical_twilight LowCardinality(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3),

    INDEX severity_set severity TYPE set(10) GRANULARITY 4,

    INDEX record_inserted_at_minmax record_inserted_at TYPE minmax GRANULARITY 1,
    INDEX raw_record_inserted_at_minmax raw_record_inserted_at TYPE minmax GRANULARITY 1,

    PROJECTION projection_weather_time
    (
        SELECT
            weather_condition,
            toStartOfHour(start_time),
            state,
            severity,
            count()
        GROUP BY
            weather_condition,
            toStartOfHour(start_time),
            state,
            severity
    )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(start_time)
ORDER BY (state, start_time, id);


CREATE TABLE IF NOT EXISTS storage.accidents_anomalies
(
    id UInt64,
    start_time DateTime64(3, 'Europe/Moscow'),
    anomaly_score Float32,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3),

    INDEX raw_record_inserted_at_minmax raw_record_inserted_at TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY record_inserted_at;


CREATE TABLE IF NOT EXISTS data_marts.accidents_hourly_mart
(
    event_hour DateTime64(3, 'Europe/Moscow'),
    state LowCardinality(String),
    severity Enum8(
        'Low' = 1,
        'Moderate' = 2,
        'High' = 3,
        'Very High' = 4
    ),

    accidents_count AggregateFunction(count),

    distance_sum AggregateFunction(sum, Float64),
    distance_avg AggregateFunction(avg, Float64),
    distance_min AggregateFunction(min, Float64),
    distance_max AggregateFunction(max, Float64),
    distance_p95 AggregateFunction(quantileTDigest(0.95), Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(event_hour)
ORDER BY (event_hour, state, severity);


CREATE MATERIALIZED VIEW IF NOT EXISTS data_marts.mv_accidents_hourly_mart TO data_marts.accidents_hourly_mart
(
    event_hour DateTime64(3, 'Europe/Moscow'),
    state LowCardinality(String),
    severity Enum8(
        'Low' = 1,
        'Moderate' = 2,
        'High' = 3,
        'Very High' = 4
    ),

    accidents_count AggregateFunction(count),

    distance_sum AggregateFunction(sum, Float64),
    distance_avg AggregateFunction(avg, Float64),
    distance_min AggregateFunction(min, Float64),
    distance_max AggregateFunction(max, Float64),
    distance_p95 AggregateFunction(quantileTDigest(0.95), Float64)
)
AS
SELECT
    toDateTime64(toStartOfHour(start_time), 3, 'Europe/Moscow') AS event_hour,

    state,
    severity,

    countState() AS accidents_count,

    sumState(toFloat64(distance)) AS distance_sum,
    avgState(toFloat64(distance)) AS distance_avg,
    minState(toFloat64(distance)) AS distance_min,
    maxState(toFloat64(distance)) AS distance_max,

    quantileTDigestState(0.95)(toFloat64(distance)) AS distance_p95
FROM storage.accidents_clean
GROUP BY (event_hour, state, severity);


CREATE VIEW IF NOT EXISTS data_marts.accidents_hourly_view
(
    event_hour DateTime64(3, 'Europe/Moscow'),
    state LowCardinality(String),
    severity Enum8(
        'Low' = 1,
        'Moderate' = 2,
        'High' = 3,
        'Very High' = 4
    ),

    accidents_count Int64,

    total_distance Float64,
    avg_distance Float64,
    min_distance Float64,
    max_distance Float64,
    p95_distance Float64
)
AS
SELECT
    event_hour,
    state,
    severity,

    countMerge(accidents_count) AS accidents_count,

    sumMerge(distance_sum) AS total_distance,
    avgMerge(distance_avg) AS avg_distance,
    minMerge(distance_min) AS min_distance,
    maxMerge(distance_max) AS max_distance,

    quantileTDigestMerge(0.95)(distance_p95) AS p95_distance
FROM data_marts.accidents_hourly_mart
GROUP BY (event_hour, state, severity);


CREATE TABLE IF NOT EXISTS data_marts.accidents_daily_mart
(
    event_date Date,
    state LowCardinality(String),
    weather_condition LowCardinality(String),

    accidents_count AggregateFunction(count),

    distance_sum AggregateFunction(sum, Float64),
    distance_avg AggregateFunction(avg, Float64),
    distance_p95 AggregateFunction(quantileTDigest(0.95), Float64),

    temperature_avg AggregateFunction(avg, Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, state, weather_condition);


CREATE MATERIALIZED VIEW IF NOT EXISTS data_marts.mv_accidents_daily_mart TO data_marts.accidents_daily_mart
(
    event_date Date,
    state LowCardinality(String),
    weather_condition LowCardinality(String),

    accidents_count AggregateFunction(count),

    distance_sum AggregateFunction(sum, Float64),
    distance_avg AggregateFunction(avg, Float64),
    distance_p95 AggregateFunction(quantileTDigest(0.95), Float64),

    temperature_avg AggregateFunction(avg, Float64)
)
AS
SELECT
    toDate(start_time) AS event_date,
    state,
    weather_condition,

    countState() AS accidents_count,

    sumState(toFloat64(distance)) AS distance_sum,
    avgState(toFloat64(distance)) AS distance_avg,

    quantileTDigestState(0.95)(toFloat64(distance)) AS distance_p95,

    avgState(temperature) AS temperature_avg
FROM storage.accidents_clean
GROUP BY (event_date, state, weather_condition);


CREATE VIEW IF NOT EXISTS data_marts.accidents_daily_view
(
    event_date Date,
    state LowCardinality(String),
    weather_condition LowCardinality(String),

    accidents_count Int64,

    total_distance Float64,
    avg_distance Float64,
    p95_distance Float64,

    avg_temperature Float64
)
AS
SELECT
    event_date,
    state,
    weather_condition,

    countMerge(accidents_count) AS accidents_count,

    sumMerge(distance_sum) AS total_distance,
    avgMerge(distance_avg) AS avg_distance,

    quantileTDigestMerge(0.95)(distance_p95) AS p95_distance,

    avgMerge(temperature_avg) AS avg_temperature
FROM data_marts.accidents_daily_mart
GROUP BY (event_date, state, weather_condition);


CREATE TABLE IF NOT EXISTS data_marts.accidents_anomalies_mart
(
    event_date Date,

    anomalies_count AggregateFunction(count),

    score_avg AggregateFunction(avg, Float32),
    score_min AggregateFunction(min, Float32),
    score_max AggregateFunction(max, Float32),
    score_p95 AggregateFunction(quantileTDigest(0.95), Float32),

    score_histogram AggregateFunction(histogram(50), Float32)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY event_date;


CREATE MATERIALIZED VIEW IF NOT EXISTS data_marts.mv_accidents_anomalies_mart TO data_marts.accidents_anomalies_mart
(
    event_date Date,

    anomalies_count AggregateFunction(count),

    score_avg AggregateFunction(avg, Float32),
    score_min AggregateFunction(min, Float32),
    score_max AggregateFunction(max, Float32),
    score_p95 AggregateFunction(quantileTDigest(0.95), Float32),

    score_histogram AggregateFunction(histogram(50), Float32)
)
AS
SELECT
    toDate(start_time) AS event_date,

    countState() AS anomalies_count,

    avgState(anomaly_score) AS score_avg,
    minState(anomaly_score) AS score_min,
    maxState(anomaly_score) AS score_max,

    quantileTDigestState(0.95)(anomaly_score) AS score_p95,

    histogramState(50)(anomaly_score) AS score_histogram
FROM storage.accidents_anomalies
GROUP BY event_date;


CREATE VIEW IF NOT EXISTS data_marts.accidents_anomalies_view
(
    event_date Date,

    anomalies_count Int64,

    avg_score Float32,
    min_score Float32,
    max_score Float32,
    p95_score Float32,

    lower Array(Float32),
    upper Array(Float32),
    height Array(Float32)
)
AS
WITH
    histogramMerge(50)(score_histogram) AS score_histogram
SELECT
    event_date,

    countMerge(anomalies_count) AS anomalies_count,

    avgMerge(score_avg) AS avg_score,
    minMerge(score_min) AS min_score,
    maxMerge(score_max) AS max_score,

    quantileTDigestMerge(0.95)(score_p95) AS p95_score,

    score_histogram.1 AS lower,
    score_histogram.2 AS upper,
    score_histogram.3 AS height
FROM data_marts.accidents_anomalies_mart
GROUP BY event_date;