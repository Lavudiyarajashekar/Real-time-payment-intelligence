import argparse
import json
import os
import random
import signal
import sys
import time
import uuid

from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Producer


CUSTOMER_FILE = Path("data/customers/customers.json")
MERCHANT_FILE = Path("data/merchants/merchants.json")

TOPIC = os.getenv("KAFKA_TOPIC_RAW", "transactions.raw")

running = True


def load_json(path: Path):
    if not path.exists():
        raise FileNotFoundError(
            f"{path} does not exist. Run the reference-data generators first."
        )

    with path.open() as file:
        return json.load(file)


def utc_now():
    return datetime.now(timezone.utc)


def iso_timestamp(dt):
    return dt.isoformat().replace("+00:00", "Z")


def generate_transaction(customers, merchants, run_id):
    customer = random.choice(customers)
    merchant = random.choice(merchants)

    amount = round(
        max(
            1.0,
            random.lognormvariate(4.2, 0.9)
        ),
        2
    )

    return {
        "transaction_id": f"TX_{uuid.uuid4().hex[:16].upper()}",
        "run_id": run_id,
        "customer_id": customer["customer_id"],
        "merchant_id": merchant["merchant_id"],
        "amount": amount,
        "currency": "USD",
        "latitude": round(
            merchant["latitude"] + random.uniform(-0.03, 0.03),
            6
        ),
        "longitude": round(
            merchant["longitude"] + random.uniform(-0.03, 0.03),
            6
        ),
        "device_id": f"DEV_{random.randint(1, 3000):05d}",
        "event_time": iso_timestamp(utc_now()),
        "event_version": 1
    }


def generate_late_transaction(customers, merchants, run_id):
    transaction = generate_transaction(
        customers,
        merchants,
        run_id
    )

    delay_minutes = random.randint(1, 30)

    event_time = utc_now() - timedelta(
        minutes=delay_minutes
    )

    transaction["event_time"] = iso_timestamp(event_time)

    return transaction


def generate_invalid_transaction(customers, merchants, run_id):
    transaction = generate_transaction(
        customers,
        merchants,
        run_id
    )

    invalid_type = random.choice([
        "negative_amount",
        "missing_customer",
        "missing_merchant",
        "missing_transaction_id"
    ])

    if invalid_type == "negative_amount":
        transaction["amount"] = -100.00

    elif invalid_type == "missing_customer":
        transaction["customer_id"] = None

    elif invalid_type == "missing_merchant":
        transaction["merchant_id"] = None

    elif invalid_type == "missing_transaction_id":
        transaction["transaction_id"] = None

    return transaction


def create_malformed_payload():
    return (
        '{"transaction_id":"BROKEN",'
        '"customer_id":"C00001",'
        '"amount":125.00'
    )


def delivery_callback(error, message):
    if error is not None:
        print(
            f"\nDelivery failed: {error}",
            file=sys.stderr
        )


def stop_handler(signum, frame):
    global running

    print("\nStopping payment simulator...")
    running = False


def save_run_manifest(run_id, stats, started_at):
    output_directory = Path("data/archive")
    output_directory.mkdir(
        parents=True,
        exist_ok=True
    )

    manifest = {
        "run_id": run_id,
        "started_at": started_at,
        "ended_at": iso_timestamp(utc_now()),
        "statistics": dict(stats)
    }

    output_path = output_directory / f"{run_id}.json"

    with output_path.open("w") as file:
        json.dump(
            manifest,
            file,
            indent=2
        )

    print(f"Run manifest saved to {output_path}")


def main():
    parser = argparse.ArgumentParser(
        description="Real-time payment Kafka simulator"
    )

    parser.add_argument(
        "--rate",
        type=float,
        default=10,
        help="Approximate events per second"
    )

    parser.add_argument(
        "--count",
        type=int,
        default=0,
        help="Number of events to generate. 0 means run continuously."
    )

    parser.add_argument(
        "--bootstrap-server",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )

    args = parser.parse_args()

    if args.rate <= 0:
        parser.error("--rate must be greater than 0.")
    if args.count < 0:
        parser.error("--count must be 0 or greater.")

    customers = load_json(CUSTOMER_FILE)
    merchants = load_json(MERCHANT_FILE)

    run_id = (
        "RUN_"
        + utc_now().strftime("%Y%m%d_%H%M%S")
    )

    started_at = iso_timestamp(utc_now())

    print("=" * 70)
    print("REAL-TIME PAYMENT SIMULATOR")
    print("=" * 70)

    print(f"Run ID:             {run_id}")
    print(f"Kafka:              {args.bootstrap_server}")
    print(f"Topic:              {TOPIC}")
    print(f"Customers:          {len(customers)}")
    print(f"Merchants:          {len(merchants)}")
    print(f"Target rate:        {args.rate} events/sec")

    if args.count:
        print(f"Target events:      {args.count}")
    else:
        print("Target events:      unlimited")

    print("=" * 70)

    producer = Producer({
        "bootstrap.servers": args.bootstrap_server,
        "client.id": "payment-simulator",
        "acks": "all"
    })

    signal.signal(signal.SIGINT, stop_handler)
    signal.signal(signal.SIGTERM, stop_handler)

    stats = Counter()

    previous_transactions = []

    sleep_time = 1 / args.rate

    sequence = 0

    while running:

        if args.count and sequence >= args.count:
            break

        event_type = random.choices(
            [
                "normal",
                "duplicate",
                "late",
                "invalid",
                "malformed"
            ],
            weights=[
                90,
                3,
                3,
                2,
                2
            ],
            k=1
        )[0]

        if event_type == "duplicate" and previous_transactions:

            transaction = random.choice(
                previous_transactions[-100:]
            ).copy()

            payload = json.dumps(transaction)

            key = transaction.get("customer_id")

        elif event_type == "late":

            transaction = generate_late_transaction(
                customers,
                merchants,
                run_id
            )

            payload = json.dumps(transaction)

            key = transaction["customer_id"]

            previous_transactions.append(transaction)

        elif event_type == "invalid":

            transaction = generate_invalid_transaction(
                customers,
                merchants,
                run_id
            )

            payload = json.dumps(transaction)

            key = transaction.get("customer_id")

            previous_transactions.append(transaction)

        elif event_type == "malformed":

            transaction = None

            payload = create_malformed_payload()

            key = None

        else:

            transaction = generate_transaction(
                customers,
                merchants,
                run_id
            )

            payload = json.dumps(transaction)

            key = transaction["customer_id"]

            previous_transactions.append(transaction)

        try:

            producer.produce(
                topic=TOPIC,
                key=key,
                value=payload,
                on_delivery=delivery_callback
            )

            producer.poll(0)

            stats[event_type] += 1
            stats["total"] += 1

            sequence += 1

        except BufferError:

            print(
                "Kafka producer buffer full. Waiting..."
            )

            producer.poll(1)

            continue

        if sequence % 100 == 0:

            print(
                f"Produced={stats['total']} | "
                f"normal={stats['normal']} | "
                f"duplicate={stats['duplicate']} | "
                f"late={stats['late']} | "
                f"invalid={stats['invalid']} | "
                f"malformed={stats['malformed']}"
            )

        if len(previous_transactions) > 1000:
            previous_transactions = previous_transactions[-1000:]

        time.sleep(sleep_time)

    print("\nFlushing outstanding Kafka messages...")

    remaining = producer.flush(10)

    if remaining:
        print(
            f"WARNING: {remaining} Kafka messages "
            "were still pending."
        )

    print("\nFinal statistics:")

    for event_type, count in stats.items():
        print(
            f"{event_type:<15}: {count}"
        )

    save_run_manifest(
        run_id,
        stats,
        started_at
    )

    print("\nPayment simulator stopped.")


if __name__ == "__main__":
    main()