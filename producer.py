import argparse
import csv
import json
import random

from confluent_kafka import Producer

config = {
    "bootstrap.servers": "localhost:9094",
}

TOPIC = "data_stream"

producer = Producer(config)


def delivery_report(err, msg):
    if err is not None:
        print(f"[ERROR] Delivery failed: {err}")


metadata = producer.list_topics(TOPIC, timeout=10)
topic_metadata = metadata.topics.get(TOPIC)

if topic_metadata is None or topic_metadata.error is not None:
    raise RuntimeError(f"Topic {TOPIC} not found")

partitions = sorted(topic_metadata.partitions.keys())

if not partitions:
    raise RuntimeError(f"No partitions found for topic {TOPIC}")

print(f"Topic: {TOPIC}, partitions: {partitions}")
print("Генератор US Accidents запущен (Ctrl+C для остановки)...")


def generate_invalid_json(line):
    variants = [
        lambda s: s[:-1],
        lambda s: s.replace(",", "", 1),
        lambda s: s[:-1] + ",}",
        lambda s: s + "}",
        lambda s: s.replace('"', "", 1),
    ]

    return random.choice(variants)(line)


def read_csv_rows(filename, offset, limit):
    with open(filename, "r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)

        if not reader.fieldnames:
            raise RuntimeError("CSV file is empty or has no header")

        for row_index, row in enumerate(reader):
            if row_index < offset:
                continue

            if limit is not None and row_index >= offset + limit:
                break

            yield row


def send_batch(batch):
    for message in batch:
        while True:
            try:
                producer.produce(
                    topic=TOPIC,
                    partition=message["partition"],
                    value=message["value"],
                    callback=delivery_report,
                )
                break
            except BufferError:
                producer.poll(1)

        producer.poll(0)

    producer.flush()


def main(filename, limit, offset, invalid_percent, batch_size):
    sent = 0
    valid = 0
    invalid = 0
    rr_index = 0
    batch = []

    print(f"\nFile: {filename}")
    print(f"Limit: {limit if limit is not None else 'Unlimited'}")
    print(f"Offset: {offset}")
    print(f"Invalid JSON: {invalid_percent}%")
    print(f"Batch size: {batch_size}")
    print(f"Partitions: {partitions}")
    print("Sending messages...\n")

    try:
        for i, row in enumerate(read_csv_rows(filename, offset, limit), start=1):
            line = json.dumps(row, ensure_ascii=False)

            is_invalid_json = random.random() < invalid_percent / 100

            if is_invalid_json:
                line = generate_invalid_json(line)
                tag = "INVALID_JSON"
                invalid += 1
            else:
                tag = "VALID"
                valid += 1

            partition = partitions[rr_index % len(partitions)]
            rr_index += 1

            batch.append(
                {
                    "value": line.encode("utf-8"),
                    "partition": partition,
                }
            )

            sent += 1

            print(
                f"[#{sent}] [{tag}] "
                f"Partition={partition}, "
                f"ID={row.get('ID', 'N/A')}"
            )

            if len(batch) >= batch_size:
                send_batch(batch)
                batch.clear()

    except KeyboardInterrupt:
        print("\nОстановка генератора...")
    except FileNotFoundError:
        print(f"\n[ERROR] File not found: {filename}")
    finally:
        if batch:
            send_batch(batch)
            batch.clear()

        remaining = producer.flush(timeout=60)

        print("\n========== RESULT ==========")
        print(f"Messages sent: {sent}")
        print(f"Valid JSON: {valid}")
        print(f"Invalid JSON: {invalid}")
        print(f"Messages not delivered: {remaining}")
        print(f"Partitions used: {partitions}")
        print("============================")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="US Accidents CSV to Kafka generator")

    parser.add_argument(
        "--file", type=str, default="US_Accidents_March23.csv", help="CSV file name"
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=10000,
        help="Maximum number of messages. 0 = unlimited",
    )

    parser.add_argument(
        "--offset", type=int, default=0, help="Number of CSV rows to skip"
    )

    parser.add_argument(
        "--invalid-percent",
        type=float,
        default=10,
        help="Percentage of messages with invalid JSON (0-100)",
    )

    parser.add_argument(
        "--batch-size",
        type=int,
        default=10000,
        help="Number of messages per batch",
    )

    args = parser.parse_args()

    if args.limit < 0:
        parser.error("--limit cannot be negative")

    if args.offset < 0:
        parser.error("--offset cannot be negative")

    if not 0 <= args.invalid_percent <= 100:
        parser.error("--invalid-percent must be between 0 and 100")

    if args.batch_size <= 0:
        parser.error("--batch-size must be greater than zero")

    main(
        filename=args.file,
        limit=None if args.limit == 0 else args.limit,
        offset=args.offset,
        invalid_percent=args.invalid_percent,
        batch_size=args.batch_size,
    )
