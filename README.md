# US Accidents - потоковая обработка данных

## 1. Паспорт датасета и Data Quality

### 1.1. Датасет

**Источник:** [US Accidents (2016-2023) на Hugging Face](https://huggingface.co/datasets/Sanjana7787/us-accidents-2016-2023).

**Предметная область:** данные о дорожно-транспортных происшествиях в США за период 2016-2023 годов. Запись содержит идентификатор и источник данных, уровень тяжести, время и координаты начала и окончания происшествия, расстояние, адресные сведения, погодные показатели, признаки дорожной инфраструктуры и признаки времени суток/сумерек.

### 1.2. Поля и их семантика

Типы приведены по предоставленной схеме ClickHouse. Единицы измерения для расстояния, температуры, давления, видимости, скорости ветра и осадков в исходном описании не указаны.

| Поле | Тип | Семантика |
|---|---|---|
| `id` | `UInt64` | Идентификатор записи о происшествии. |
| `source` | `Enum8('MapQuest' = 1, 'Bing' = 2, 'Anonymized' = 3)` | Источник данных. |
| `severity` | `Enum8('Low' = 1, 'Moderate' = 2, 'High' = 3, 'Very High' = 4)` | Уровень тяжести происшествия. |
| `start_time` | `DateTime64(3, 'Europe/Moscow')` | Дата и время начала происшествия. |
| `end_time` | `DateTime64(3, 'Europe/Moscow')` | Дата и время окончания происшествия. |
| `start_lat` | `Float64` | Широта координат начала происшествия. |
| `start_lng` | `Float64` | Долгота координат начала происшествия. |
| `end_lat` | `Nullable(Float64)` | Широта координат окончания происшествия. |
| `end_lng` | `Nullable(Float64)` | Долгота координат окончания происшествия. |
| `distance` | `Decimal(10, 2)` | Значение расстояния, связанного с происшествием. |
| `description` | `Nullable(String)` | Текстовое описание происшествия. |
| `street` | `Nullable(String)` | Улица. |
| `city` | `Nullable(String)` | Город. |
| `county` | `Nullable(String)` | Округ. |
| `state` | `LowCardinality(String)` | Штат. |
| `zipcode` | `Nullable(String)` | Почтовый индекс. |
| `country` | `LowCardinality(String)` | Страна. |
| `timezone` | `LowCardinality(String)` | Часовой пояс. |
| `airport_code` | `Nullable(String)` | Код аэропорта. |
| `weather_timestamp` | `DateTime64(3, 'Europe/Moscow')` | Дата и время погодного наблюдения. |
| `temperature` | `Float64` | Температура. |
| `wind_chill` | `Nullable(Float64)` | Ощущаемая температура с учётом ветраа. |
| `humidity` | `Nullable(Float64)` | Влажность. Проверяется в диапазоне от 0 до 100. |
| `pressure` | `Nullable(Float64)` | Давление |
| `visibility` | `Float64` | Видимость. |
| `wind_direction` | `LowCardinality(String)` | Направление ветра. |
| `wind_speed` | `Nullable(Float64)` | Скорость ветра. |
| `precipitation` | `Nullable(Float64)` | Осадкиа. |
| `weather_condition` | `LowCardinality(String)` | Погодные условия. |
| `amenity` | `UInt8` | Признак наличия объекта интереса `amenity`. |
| `bump` | `UInt8` | Признак наличия неровности (`bump`). |
| `crossing` | `UInt8` | Признак пешеходного перехода (`crossing`). |
| `give_way` | `UInt8` | Признак знака/условия уступить дорогу (`give_way`). |
| `junction` | `UInt8` | Признак перекрёстка/соединения дорог (`junction`). |
| `no_exit` | `UInt8` | Признак тупика/отсутствия выезда (`no_exit`). |
| `railway` | `UInt8` | Признак железнодорожного объекта (`railway`). |
| `roundabout` | `UInt8` | Признак кругового движения (`roundabout`). |
| `station` | `UInt8` | Признак станции (`station`). |
| `stop` | `UInt8` | Признак знака/объекта остановки (`stop`). |
| `traffic_calming` | `UInt8` | Признак средства успокоения движения (`traffic_calming`). |
| `traffic_signal` | `UInt8` | Признак светофора (`traffic_signal`). |
| `turning_loop` | `UInt8` | Признак петли для разворота (`turning_loop`). |
| `sunrise_sunset` | `LowCardinality(String)` | Признак времени суток относительно восхода/заката: `Day` или `Night`. |
| `civil_twilight` | `LowCardinality(String)` | Признак гражданских сумерек: `Day` или `Night`. |
| `nautical_twilight` | `LowCardinality(String)` | Признак навигационных сумерек: `Day` или `Night`. |
| `astronomical_twilight` | `LowCardinality(String)` | Признак астрономических сумерек: `Day` или `Night`. |

### 1.3. Правила качества данных

Проверки выполняются выражением `multiIf`. Возвращается код первой сработавшей проверки; если ни одна проверка не сработала, возвращается `unknown_error`.

| Поле / группа | Проверяемая аномалия | `error_reason` | Граница и её смысл |
|---|---|---|---|
| `_error` | В поле ошибки парсинга содержится непустое значение: `ifNull(length(_error), 0) > 0`. | `kafka_json_parse_error` | Фиксирует синтаксически некорректное JSON-сообщение, для которого заполнено `_error`. |
| `id` | Значение не соответствует регулярному выражению `^.+-\d+$`. | `bad_id` | Проверяется формат идентификатора: непустая часть, дефис и завершающая последовательность цифр. |
| `source` | Значение отсутствует или не входит в `('Source1', 'Source2', 'Source3')`. | `bad_source` | Допустимые значения заданы перечислением в самой проверке. |
| `severity` | Значение отсутствует или не входит в `('1', '2', '3', '4')`. | `bad_severity` | Допустимы четыре закодированных уровня тяжести. |
| `start_time` | Не удаётся преобразовать значение в `DateTime64(3, 'Europe/Moscow')`. | `bad_start_time` | Значение должно быть корректной датой и временем в формате, поддерживаемом преобразованием. |
| `end_time` | Не удаётся преобразовать значение в `DateTime64(3, 'Europe/Moscow')`. | `bad_end_time` | Значение должно быть корректной датой и временем. |
| `start_time`, `end_time` | Время окончания меньше или равно времени начала. | `end_time_le_start_time` | Окончание должно происходить строго позже начала: `end_time > start_time`. |
| `start_lat` | Значение не преобразуется в `Float64` или выходит за диапазон `[-90, 90]`. | `bad_start_lat` | Географическая широта ограничена диапазоном от −90° до 90°. |
| `start_lng` | Значение не преобразуется в `Float64` или выходит за диапазон `[-180, 180]`. | `bad_start_lng` | Географическая долгота ограничена диапазоном от −180° до 180°. |
| `end_lat` | Непустое значение не преобразуется в `Float64` или выходит за диапазон `[-90, 90]`. `NULL` и пустое значение допускаются. | `bad_end_lat` | Для широты окончания используются те же географические границы; поле может отсутствовать. |
| `end_lng` | Непустое значение не преобразуется в `Float64` или выходит за диапазон `[-180, 180]`. `NULL` и пустое значение допускаются. | `bad_end_lng` | Для долготы окончания используются те же географические границы; поле может отсутствовать. |
| `distance` | Значение не преобразуется в `Decimal64` с масштабом 2 или меньше нуля. | `bad_distance` | Отрицательное расстояние не допускается; нижняя граница - 0. Верхняя граница в проверке не задана. |
| `state` | Значение `NULL` или пустая строка. | `bad_state` | Штат обязателен для записи. |
| `country` | Значение `NULL` или пустая строка. | `bad_country` | Страна обязательна для записи. |
| `timezone` | Значение `NULL` или пустая строка. | `bad_timezone` | Часовой пояс обязателен для записи. |
| `weather_timestamp` | Не удаётся преобразовать значение в `DateTime64(3, 'Europe/Moscow')`. | `bad_weather_timestamp` | Временная отметка погодного наблюдения должна быть корректной датой и временем. |
| `temperature` | Значение не преобразуется в `Float64`. | `bad_temperature` | Проверяется числовой формат; физический диапазон температур в правиле не задан. |
| `wind_chill` | Непустое значение не преобразуется в `Float64`. `NULL` и пустое значение допускаются. | `bad_wind_chill` | Проверяется числовой формат необязательного показателя; диапазон не задан. |
| `humidity` | Непустое значение не преобразуется в `Float64` или выходит за диапазон `[0, 100]`. `NULL` и пустое значение допускаются. | `bad_humidity` | Влажность ограничена диапазоном от 0 до 100. |
| `pressure` | Непустое значение не преобразуется в `Float64`. `NULL` и пустое значение допускаются. | `bad_pressure` | Проверяется числовой формат; диапазон давления в правиле не задан. |
| `visibility` | Значение не преобразуется в `Float64`. | `bad_visibility` | Проверяется числовой формат; нижняя и верхняя границы в правиле не заданы. |
| `wind_speed` | Непустое значение не преобразуется в `Float64`. `NULL` и пустое значение допускаются. | `bad_wind_speed` | Проверяется числовой формат необязательного показателя; диапазон не задан. |
| `precipitation` | Непустое значение не преобразуется в `Float64`. `NULL` и пустое значение допускаются. | `bad_precipitation` | Проверяется числовой формат необязательного показателя; диапазон не задан. |
| `amenity` | Значение отсутствует или после `lowerUTF8` не входит в `('true', 'false')`. | `bad_amenity` | Допустимы два логических значения. |
| `bump` | Значение отсутствует или после `lowerUTF8` не входит в `('true', 'false')`. | `bad_bump` | Допустимы два логических значения. |
| `crossing` | Значение отсутствует или после `lowerUTF8` не входит в `('true', 'false')`. | `bad_crossing` | Допустимы два логических значения. |
| `give_way` | Значение отсутствует или после `lowerUTF8` не входит в `('true', 'false')`. | `bad_give_way` | Допустимы два логических значения. |
| `junction` | Значение отсутствует или после `lowerUTF8` не входит в `('true', 'false')`. | `bad_junction` | Допустимы два логических значения. |
| `no_exit` | Значение отсутствует или после `lowerUTF8` не входит в `('true', 'false')`. | `bad_no_exit` | Допустимы два логических значения. |
| `railway` | Значение отсутствует или после `lowerUTF8` не входит в `('true', 'false')`. | `bad_railway` | Допустимы два логических значения. |
| `roundabout` | Значение отсутствует или после `lowerUTF8` не входит в `('true', 'false')`. | `bad_roundabout` | Допустимы два логических значения. |
| `station` | Значение отсутствует или после `lowerUTF8` не входит в `('true', 'false')`. | `bad_station` | Допустимы два логических значения. |
| `stop` | Значение отсутствует или после `lowerUTF8` не входит в `('true', 'false')`. | `bad_stop` | Допустимы два логических значения. |
| `traffic_calming` | Значение отсутствует или после `lowerUTF8` не входит в `('true', 'false')`. | `bad_traffic_calming` | Допустимы два логических значения. |
| `traffic_signal` | Значение отсутствует или после `lowerUTF8` не входит в `('true', 'false')`. | `bad_traffic_signal` | Допустимы два логических значения. |
| `turning_loop` | Значение отсутствует или после `lowerUTF8` не входит в `('true', 'false')`. | `bad_turning_loop` | Допустимы два логических значения. |
| `sunrise_sunset` | Значение отсутствует или не входит в `('Day', 'Night')`. | `bad_sunrise_sunset` | Допустимы категории `Day` и `Night`. |
| `civil_twilight` | Значение отсутствует или не входит в `('Day', 'Night')`. | `bad_civil_twilight` | Допустимы категории `Day` и `Night`. |
| `nautical_twilight` | Значение отсутствует или не входит в `('Day', 'Night')`. | `bad_nautical_twilight` | Допустимы категории `Day` и `Night`. |
| `astronomical_twilight` | Значение отсутствует или не входит в `('Day', 'Night')`. | `bad_astronomical_twilight` | Допустимы категории `Day` и `Night`. |
| Остальные случаи | Ни одно из перечисленных условий не сработало. | `unknown_error` | Резервный код `multiIf`. |

## 2. Архитектура системы
![Pipeline](docs/pipeline.svg)

## 3. Исходный код

### 3.1. Подход генератора потока

Генератор читает CSV-файл через `csv.DictReader` с кодировкой `utf-8-sig`, пропускает заданное число строк (`offset`) и обрабатывает не более заданного количества строк (`limit`). Каждая строка сериализуется в JSON с `ensure_ascii=False`.

Далее для каждого сообщения случайным образом определяется, будет ли оно отправлено в исходном виде или будет испорчено синтаксически. Вероятность задаётся параметром `invalid_percent`. Для порчи JSON случайно выбирается один из пяти вариантов:

1. Удаление закрывающей фигурной скобки.
2. Удаление первой запятой.
3. Добавление лишней запятой перед закрывающей фигурной скобкой.
4. Добавление лишней закрывающей фигурной скобки.
5. Удаление первой двойной кавычки.

Сообщения отправляются в Kafka в топик `data_stream` через брокер `localhost:9094`. Перед отправкой генератор получает метаданные топика, проверяет его наличие и наличие партиций. Список партиций сортируется; партиция для следующего сообщения выбирается циклически, по round-robin.

При переполнении буфера Producer вызывается `poll(1)`. После постановки сообщения в очередь вызывается `poll(0)`. После каждого количества сообщений, кратного `batch_size`, выполняется `flush()`. При завершении выполняется итоговый `flush(timeout=60)` и печатаются счётчики отправленных, валидных и синтаксически испорченных сообщений, а также число недоставленных сообщений.

Параметры командной строки:

| Параметр | Значение по умолчанию | Назначение |
|---|---:|---|
| `--file` | `US_Accidents_March23.csv` | Имя входного CSV-файла. |
| `--limit` | `10000` | Максимальное количество сообщений; `0` означает обработку без ограничения. |
| `--offset` | `0` | Количество строк CSV, которые нужно пропустить. |
| `--invalid-percent` | `10` | Процент сообщений с синтаксически некорректным JSON; допустимый диапазон - от 0 до 100. |
| `--batch-size` | `10000` | Количество сообщений между вызовами `flush`. |

**Ограничение фактической реализации:** генератор явно создаёт валидные JSON-сообщения и синтаксически битые JSON-сообщения. Отдельной логики изменения значений полей для целенаправленного создания бизнес-аномалий в приведённом коде нет. Строки с аномальными значениями, уже присутствующими в CSV, сериализуются без такой дополнительной модификации.

## 4. Доказательная база

### 4.1. Kafka CLI: топик и consumer groups

Команда проверки топика:

```bash
/opt/kafka/bin/kafka-topics.sh --describe --bootstrap-server kafka:9092 --topic data_stream
```

Результат:

| Параметр | Значение |
|---|---:|
| Topic | `data_stream` |
| PartitionCount | `3` |
| ReplicationFactor | `1` |
| Partition 0 - Leader | `1` |
| Partition 1 - Leader | `1` |
| Partition 2 - Leader | `1` |

Команда проверки consumer groups:

```bash
/opt/kafka/bin/kafka-consumer-groups.sh --describe --bootstrap-server kafka:9092 --all-groups
```

Результат для `airflow_kafka_watcher_group`:

| Topic | Partition | CURRENT-OFFSET | LOG-END-OFFSET | LAG |
|---|---:|---:|---:|---:|
| `data_stream` | 0 | 10315 | 10315 | 0 |
| `data_stream` | 1 | 10313 | 10313 | 0 |
| `data_stream` | 2 | 10312 | 10312 | 0 |

Результат для `clickhouse_kafka_group`:

| Topic | Partition | CURRENT-OFFSET | LOG-END-OFFSET | LAG |
|---|---:|---:|---:|---:|
| `data_stream` | 0 | 10315 | 10315 | 0 |
| `data_stream` | 1 | 10313 | 10313 | 0 |
| `data_stream` | 2 | 10312 | 10312 | 0 |

Во всех шести строках `CURRENT-OFFSET` равен `LOG-END-OFFSET`, а `LAG = 0`. Это подтверждает отсутствие отставания обеих групп.
### 4.2. Deferrable-режим в Airflow UI
![Deffered](docs/deferred.png)

### 4.3. Микробатчи `ConsumeFromTopicOperator`

Используется пользовательский оператор `ConsumeFromTopicWithTimeoutOperator`, наследующий `ConsumeFromTopicOperator`. Он завершает чтение при наступлении одного из двух условий:

- достигнуто максимальное количество сообщений `max_messages`;
- истекло максимальное время ожидания `max_wait_seconds`.

В остальном параметры и функциональность наследуются от `ConsumeFromTopicOperator`. В приведённом коде поддерживаются callback для отдельного сообщения (`apply_function`) и callback для всего батча (`apply_function_batch`); одновременно задавать оба варианта запрещено. При `commit_cadence="end_of_operator"` оффсеты коммитятся после завершения чтения оператором. Consumer закрывается в блоке `finally`.

Фрагмент лога:

```text
[2026-12-10, 13:24:04 UTC] {microbatch.py:87} INFO - Starting Kafka micro-batch: max_messages=10000, max_wait_seconds=30
[2026-12-10, 13:24:04 UTC] {microbatch.py:160} INFO - Processed 1000 messages in current task
[2026-12-10, 13:24:04 UTC] {microbatch.py:160} INFO - Processed 2000 messages in current task
[2026-12-10, 13:24:04 UTC] {microbatch.py:160} INFO - Processed 3000 messages in current task
[2026-12-10, 13:24:04 UTC] {microbatch.py:160} INFO - Processed 4000 messages in current task
[2026-12-10, 13:24:04 UTC] {microbatch.py:160} INFO - Processed 5000 messages in current task
[2026-12-10, 13:24:04 UTC] {microbatch.py:160} INFO - Processed 6000 messages in current task
[2026-12-10, 13:24:04 UTC] {microbatch.py:160} INFO - Processed 7000 messages in current task
[2026-12-10, 13:24:04 UTC] {microbatch.py:160} INFO - Processed 8000 messages in current task
[2026-12-10, 13:24:04 UTC] {microbatch.py:160} INFO - Processed 9000 messages in current task
[2026-12-10, 13:24:05 UTC] {microbatch.py:160} INFO - Processed 9998 messages in current task
[2026-12-10, 13:24:34 UTC] {microbatch.py:109} INFO - Maximum waiting time reached: 30 seconds
[2026-12-10, 13:24:34 UTC] {microbatch.py:172} INFO - Committing Kafka offsets: end_of_operator
```

В данном запуске обработано 9998 сообщений. Задача завершилась по временному ограничению в 30 секунд, после чего выполнился commit с cadence `end_of_operator`.

### 4.4. XCom и карантин ошибок

Значения XCom:

| Задача | XCom key | Значение |
|---|---|---:|
| `load_valid_data` | `return_value` | `18771` |
| `load_error_data` | `return_value` | `1229` |

Результат `check_results`:

```json
{
  "inserted_errors": 1229,
  "inserted_rows": 18771
}
```

Результат группировки в `staging.accidents_errors`:

```sql
SELECT
    count() AS count,
    error_reason
FROM staging.accidents_errors
GROUP BY error_reason;
```

| count | error_reason |
|---:|---|
| 15093 | `bad_temperature` |
| 456 | `bad_timezone` |
| 7055 | `bad_visibility` |
| 1028 | `kafka_json_parse_error` |
| 1513 | `bad_sunrise_sunset` |

XCom отражает 18771 вставленную валидную строку и 1229 строк ошибок в приведённом результате задачи. Приведённая группировка `staging.accidents_errors` показывает отдельные значения счётчиков по причинам ошибок; её сумма не совпадает с `1229`. В запросе группировки не указано ограничение по временному интервалу или конкретному запуску, поэтому эти результаты не следует считать одним и тем же срезом данных.

### 4.5. Сверка баланса между слоями

Результат сверки:

| raw_count | valid_count | errors_count | processed_count | difference | check_result |
|---:|---:|---:|---:|---:|---|
| 1000000 | 976211 | 23789 | 1000000 | 0 | `OK: потерь нет` |

Запрос сверяет количество строк в `staging.accidents_raw` с суммой строк, возвращаемых параметризованными представлениями валидных данных и ошибок, за интервал от минимального до максимального `record_inserted_at`:

```sql
WITH
    (SELECT min(record_inserted_at) FROM staging.accidents_raw) AS inserted_start,
    (SELECT max(record_inserted_at) FROM staging.accidents_raw) AS inserted_end,
    (
        SELECT count()
        FROM staging.accidents_raw
        WHERE record_inserted_at > inserted_start
          AND record_inserted_at <= inserted_end
    ) AS raw_count,
    (
        SELECT count()
        FROM staging.accidents_valid_view(
            inserted_at_start = inserted_start,
            inserted_at_end = inserted_end
        )
    ) AS valid_count,
    (
        SELECT count()
        FROM staging.accidents_errors_view(
            inserted_at_start = inserted_start,
            inserted_at_end = inserted_end
        )
    ) AS errors_count
SELECT
    raw_count,
    valid_count,
    errors_count,
    valid_count + errors_count AS processed_count,
    raw_count - valid_count - errors_count AS difference,
    if(
        raw_count = valid_count + errors_count,
        'OK: потерь нет',
        'ERROR: обнаружены потери или пересечения'
    ) AS check_result;
```

Для приведённого результата `raw_count = valid_count + errors_count`; разница равна нулю.

### 4.6.1. Сравнение производительности запросов

Данные приведены по `system.query_log`; в описании измерения указано использование `SETTINGS use_query_cache = 0`.

| Вариант | query_id | query_duration_ms | read_rows | read_bytes | memory_usage |
|---|---|---:|---:|---:|---:|
| Из витрины (`data_marts`) | `eb5929d1-e2ad-41e5-bb94-381d78deb232` | 42 | 1591 | 345.31 KiB | 6.52 MiB |
| Из типизированных данных (`storage`) | `577fc1a7-952e-48dd-ae64-191969eddfac` | 463 | 1006795 | 24.06 MiB | 91.20 MiB |
| Из сырых данных (`staging`) | `6febb742-7316-4804-b6a8-118fca7b0235` | 315 | 1030940 | 80.54 MiB | 113.37 MiB |

В приведённых измерениях запрос к `data_marts` имеет наименьшие `query_duration_ms`, `read_rows`, `read_bytes` и `memory_usage` среди трёх указанных вариантов.

### 4.6.2. Подтверждение использования projection

Определение проекции `projection_weather_time`:

```sql
PROJECTION projection_weather_time
(
    SELECT
        weather_condition,
        toStartOfHour(start_time),
        state,
        severity,
        count()
    GROUP BY (weather_condition, toStartOfHour(start_time), state, severity)
)
```

Фрагмент `EXPLAIN`:

```text
Output: weather_condition, toStartOfHour(start_time), state, severity, count()

Aggregating
│  Keys: weather_condition, toStartOfHour(start_time), state, severity
│  Aggregates: count()
│  Skip merging: 0
└──ReadFromMergeTree (projection_weather_time)
      Read type: Default
      Parts: 67 | Granules: 91
      Output: weather_condition, toStartOfHour(start_time), state, severity, count()
```

План явно содержит `ReadFromMergeTree (projection_weather_time)`, то есть запрос использует указанную проекцию. В плане указано 67 parts и 91 granule.

Сравнение замеров без проекции и с проекцией:

| Вариант | query_id | query_duration_ms | read_rows | read_bytes | memory_usage |
|---|---|---:|---:|---:|---:|
| Без проекции | `b8b877cc-6ad4-424b-ad4d-83318c37d269` | 458 | 1006795 | 10.60 MiB | 100.32 MiB |
| С проекцией | `4f67d477-7faf-4734-9a30-96a8ffb380ce` | 333 | 534514 | 11.77 MiB | 116.26 MiB |

В приведённой паре замеров с проекцией `query_duration_ms` уменьшился с 458 до 333 мс, а `read_rows` - с 1006795 до 534514. `read_bytes` и `memory_usage` в этом замере увеличились.

### 4.6.3. Подтверждение работы skip index

Проверяемый запрос считает количество записей с `severity = 'Very High'`. Фрагмент `EXPLAIN`:

```text
Output: count()

Aggregating
│  Keys:
│  Aggregates: count()
│  Skip merging: 0
└──Filter ((WHERE + Change column names to column identifiers))
   │  Filter column: severity = 'Very High'
   └──ReadFromMergeTree (storage.accidents_clean)
         Read type: Default
         Parts: 56 | Granules: 132
         Output: severity
         Indexes:
           Min-Max
             Condition: true
             Parts: 67/67
             Granules: 144/144
           Partition
             Condition: true
             Parts: 67/67
             Granules: 144/144
           Statistics
             Keys:
               severity
             Parts: 66/67
             Granules: 143/144
           PrimaryKey
             Condition: true
             Parts: 66/66
             Granules: 143/143
           Skip
             Name: severity_set
             Description: set GRANULARITY 4
             Condition: (severity in [4, 4])
             Parts: 56/66
             Granules: 132/143
           Ranges: 56
```

В плане показан skip index `severity_set` типа `set` с `GRANULARITY 4`. Для условия `severity in [4, 4]` в секции `Skip` указано 56 из 66 parts и 132 из 143 granules. Итоговый узел чтения показывает 56 parts и 132 granules.
