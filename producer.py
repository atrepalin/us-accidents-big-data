import json
import random
import time
from datetime import datetime, timedelta

from confluent_kafka import Producer

config = {
    "bootstrap.servers": "localhost:9094",
}

producer = Producer(config)
topic = "data_stream"

metadata = producer.list_topics(topic, timeout=10)
topic_metadata = metadata.topics.get(topic)

if topic_metadata is None or topic_metadata.error is not None:
    raise RuntimeError(f"Topic {topic} not found")

partitions = sorted(topic_metadata.partitions.keys())

if not partitions:
    raise RuntimeError(f"No partitions found for topic {topic}")

print(f"Topic: {topic}, partitions: {partitions}")
print("Генератор US Accidents запущен (Ctrl+C для остановки)...")


def delivery_report(err, msg):
    if err is not None:
        print(f"[ERROR] Delivery failed: {err}")


def random_datetime():
    start = datetime(2016, 1, 1)
    end = datetime(2023, 12, 31)

    delta = end - start
    random_seconds = random.randint(0, int(delta.total_seconds()))

    return start + timedelta(seconds=random_seconds)


def generate_invalid_json(i):
    variants = [
        '{"ID": "BROKEN_' + str(i) + '", "Severity": 2',  # Нет закрывающей скобки
        '{"ID": "BROKEN_' + str(i) + '", "Start_Time": }',  # Нет значения
        '{"ID": "BROKEN_' + str(i) + '", "Severity": "2",}',  # Лишняя запятая
        '{"ID": "BROKEN_' + str(i) + '" "Severity": "2"}',  # Нет запятой
        "{INVALID JSON MESSAGE}",  # Полностью некорректный JSON
    ]

    return random.choice(variants)


def generate_accident(i):
    is_error = i % 5 == 0

    start_time = random_datetime()
    duration = random.randint(5, 180)

    end_time = start_time + timedelta(minutes=duration)

    lat = round(random.uniform(25.0, 48.0), 6)
    lng = round(random.uniform(-124.0, -67.0), 6)

    end_lat = lat + random.uniform(-0.05, 0.05)
    end_lng = lng + random.uniform(-0.05, 0.05)

    distance = -3.5 if is_error else round(random.uniform(0.1, 20.0), 2)

    severity = random.randint(1, 4)

    temperature = round(random.uniform(-10, 105), 1)
    humidity = random.randint(10, 100)

    wind_speed = round(random.uniform(0, 40), 1)
    precipitation = round(random.uniform(0, 0.5), 2)

    accident = {
        "ID": f"TEST-{i}",
        "Source": random.choice(["Source1", "Source2", "Source3"]),
        "Severity": str(severity),
        "Start_Time": start_time.strftime("%Y-%m-%d %H:%M:%S"),
        "End_Time": end_time.strftime("%Y-%m-%d %H:%M:%S"),
        "Start_Lat": str(lat),
        "Start_Lng": str(lng),
        "End_Lat": str(round(end_lat, 6)),
        "End_Lng": str(round(end_lng, 6)),
        "Distance(mi)": str(distance),
        "Description": (
            "TEST: Invalid negative accident distance"
            if is_error
            else "Test traffic accident on road"
        ),
        "Street": random.choice(
            [
                "Main Street",
                "Broadway",
                "Washington Street",
                "Park Avenue",
            ]
        ),
        "City": random.choice(
            [
                "New York",
                "Los Angeles",
                "Chicago",
                "Houston",
                "Phoenix",
            ]
        ),
        "County": random.choice(
            [
                "New York County",
                "Los Angeles County",
                "Cook County",
            ]
        ),
        "State": random.choice(["NY", "CA", "IL", "TX", "AZ"]),
        "Zipcode": str(random.randint(10000, 99999)),
        "Country": "US",
        "Timezone": "US/Eastern",
        "Airport_Code": random.choice(["JFK", "LAX", "ORD", "IAH"]),
        "Weather_Timestamp": start_time.strftime("%Y-%m-%d %H:%M:%S"),
        "Temperature(F)": str(temperature),
        "Wind_Chill(F)": str(round(temperature - random.uniform(0, 10), 1)),
        "Humidity(%)": str(humidity),
        "Pressure(in)": str(round(random.uniform(28.0, 31.0), 2)),
        "Visibility(mi)": str(round(random.uniform(1, 10), 1)),
        "Wind_Direction": random.choice(["N", "NE", "E", "SE", "S", "SW", "W", "NW"]),
        "Wind_Speed(mph)": str(wind_speed),
        "Precipitation(in)": str(precipitation),
        "Weather_Condition": random.choice(
            [
                "Clear",
                "Cloudy",
                "Mostly Cloudy",
                "Rain",
                "Light Rain",
                "Fog",
                "Snow",
            ]
        ),
        "Amenity": random.choice(["True", "False"]),
        "Bump": random.choice(["True", "False"]),
        "Crossing": random.choice(["True", "False"]),
        "Give_Way": random.choice(["True", "False"]),
        "Junction": random.choice(["True", "False"]),
        "No_Exit": random.choice(["True", "False"]),
        "Railway": random.choice(["True", "False"]),
        "Roundabout": random.choice(["True", "False"]),
        "Station": random.choice(["True", "False"]),
        "Stop": random.choice(["True", "False"]),
        "Traffic_Calming": random.choice(["True", "False"]),
        "Traffic_Signal": random.choice(["True", "False"]),
        "Turning_Loop": random.choice(["True", "False"]),
        "Sunrise_Sunset": random.choice(["Day", "Night"]),
        "Civil_Twilight": random.choice(["Day", "Night"]),
        "Nautical_Twilight": random.choice(["Day", "Night"]),
        "Astronomical_Twilight": random.choice(["Day", "Night"]),
    }

    return accident, is_error


i = 1
rr_index = 0

try:
    while True:
        is_invalid_json = i % 10 == 0
        is_error = i % 5 == 0 and not is_invalid_json

        if is_invalid_json:
            line = generate_invalid_json(i)
            tag = "INVALID_JSON"
        else:
            msg_data, is_error = generate_accident(i)
            line = json.dumps(msg_data, ensure_ascii=False)
            tag = "INVALID_DATA" if is_error else "VALID"

        partition = partitions[rr_index % len(partitions)]
        rr_index += 1

        producer.produce(
            topic=topic,
            partition=partition,
            value=line.encode("utf-8"),
            callback=delivery_report,
        )

        producer.poll(0)

        print(
            f"[#{i}] [{tag}] "
            f"Partition={partition}, "
            f"ID={msg_data['ID']}, "
            f"Severity={msg_data['Severity']}, "
            f"State={msg_data['State']}, "
            f"Distance={msg_data['Distance(mi)']}"
        )

        i += 1
        time.sleep(0.5)

except KeyboardInterrupt:
    print("\nОстановка генератора...")

finally:
    producer.flush()
    print("Все сообщения обработаны.")
