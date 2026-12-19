"""Generate CartZeus shopping events for Kafka or preview them offline."""
import argparse
import json
import math
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

CATALOG = {
    "electronics": [("sku-101", 349.0), ("sku-102", 1299.0), ("sku-103", 89.0), ("sku-104", 1999.0)],
    "fashion": [("sku-201", 59.0), ("sku-202", 120.0), ("sku-203", 35.0)],
    "home": [("sku-301", 210.0), ("sku-302", 45.0), ("sku-303", 599.0)],
    "sports": [("sku-401", 80.0), ("sku-402", 150.0)],
    "books": [("sku-501", 15.0), ("sku-502", 24.0)],
}
COUNTRIES = ["FR", "FR", "FR", "DE", "ES", "IT", "BE", "GB"]
N_USERS = 500

BAD_PAYLOAD = '{"event_id": "broken", "event_time": '


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def make_event(user_id, event_type, now, event_time=None):
    category = random.choice(list(CATALOG))
    sku, price = random.choice(CATALOG[category])
    event = {
        "event_id": str(uuid.uuid4()),
        "event_time": iso(event_time or now),
        "user_id": user_id,
        "session_id": f"s-{user_id}-{now.strftime('%H%M')}",
        "event_type": event_type,
        "product_id": sku,
        "category": category,
        "country": random.choice(COUNTRIES),
    }
    if event_type == "purchase":
        event["amount"] = round(price * random.choice([1, 1, 1, 2]), 2)
    return event


def normal_events(now, args):
    user_id = f"u{random.randint(1, N_USERS)}"
    event_type = random.choices(["view", "add_to_cart", "purchase"], weights=[70, 20, 10])[0]
    event_time = None
    if random.random() < args.late_rate:
        event_time = now - timedelta(seconds=random.randint(args.late_min, args.late_max))
    return [make_event(user_id, event_type, now, event_time)]


def fraud_burst(now):
    """Five distinct purchases share one user and event timestamp."""
    user_id = f"u{random.randint(1, N_USERS)}"
    events = [make_event(user_id, "purchase", now) for _ in range(5)]
    for e in events:
        e["amount"] = round(random.uniform(900, 2500), 2)
    return events


def demo_messages(anchor):
    """Fixed test cases relative to an aligned UTC boundary, with stable replay IDs."""
    run_id = int(anchor.timestamp())

    def purchase(case, seconds):
        sku, amount = CATALOG["electronics"][3 if case == "price" else 0]
        at = anchor + timedelta(seconds=seconds)
        user = f"demo-{case}-{run_id}"
        event = {
            "event_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"cartzeus/{user}/{seconds}")),
            "event_time": iso(at),
            "user_id": user,
            "session_id": f"s-{user}-{at:%H%M}",
            "event_type": "purchase",
            "product_id": sku,
            "category": "electronics",
            "country": "FR",
            "amount": amount,
        }
        return user, json.dumps(event)

    # Repeating the same second here deliberately replays the exact same message.
    for offset in (-10, -9, -9, -8, -7, -6):
        yield purchase("burst", offset)
    for offset in (-10, -9, -9, -8, -7):
        yield purchase("duplicate", offset)
    for offset in (-13, -12, -11, -10, -9):
        yield purchase("split", offset)

    # A newer purchase on the same Kafka key precedes the fifth old purchase.
    # This models out-of-order arrival without sleeping for four minutes.
    for offset in (-250, -249, -248, -247, -6, -246):
        yield purchase("late", offset)
    yield purchase("price", -5)
    yield f"demo-bad-{run_id}", BAD_PAYLOAD


def stream_events(args):
    start = time.perf_counter()
    next_burst = start + args.burst_every
    while True:
        tick = time.perf_counter()
        if args.seconds and tick - start >= args.seconds:
            return
        now = datetime.now(timezone.utc)
        yield from normal_events(now, args)
        if args.burst_every and tick >= next_burst:
            yield from fraud_burst(now)
            next_burst = tick + args.burst_every
        delay = 1 / args.rate - (time.perf_counter() - tick)
        if args.seconds:
            delay = min(delay, start + args.seconds - time.perf_counter())
        time.sleep(max(0, delay))


def stream_messages(args):
    for index, event in enumerate(stream_events(args), start=1):
        message = event["user_id"], json.dumps(event)
        yield message
        if random.random() < args.duplicate_rate:
            yield message
        if args.bad_every and index % args.bad_every == 0:
            yield event["user_id"], BAD_PAYLOAD


def utc_boundary(value):
    try:
        anchor = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected UTC like 2026-12-17T14:03:30Z") from exc
    if anchor.second % 10:
        raise argparse.ArgumentTypeError("use a UTC boundary divisible by 10 seconds")
    return anchor


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:29092"))
    parser.add_argument("--topic", default=os.getenv("TOPIC", "clicks"))
    parser.add_argument("--dry-run", action="store_true", help="print raw values without Kafka")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--demo", action="store_true", help="emit the CartZeus cases once, then exit")
    mode.add_argument("--demo-at", type=utc_boundary, metavar="UTC", help="replay a demo boundary")
    mode.add_argument("--seconds", type=float, default=0, help="limit live runtime (0 = forever)")
    parser.add_argument("--rate", type=float, default=os.getenv("EVENTS_PER_SEC", "20"))
    parser.add_argument("--burst-every", type=int, default=os.getenv("FRAUD_EVERY_SEC", "45"))
    parser.add_argument("--duplicate-rate", type=float, default=os.getenv("DUPLICATE_RATE", "0.03"))
    parser.add_argument("--late-rate", type=float, default=os.getenv("LATE_RATE", "0.03"))
    parser.add_argument("--late-min", type=int, default=os.getenv("LATE_MIN_SEC", "60"))
    parser.add_argument("--late-max", type=int, default=os.getenv("LATE_MAX_SEC", "240"))
    parser.add_argument("--bad-every", type=int, default=os.getenv("BAD_EVERY", "100"))
    args = parser.parse_args(argv)
    if not args.topic.strip() or args.topic == "alerts":
        parser.error("use an input topic such as clicks; alerts belongs to the Spark detector")
    if not math.isfinite(args.rate) or args.rate <= 0:
        parser.error("--rate must be positive and finite")
    if not math.isfinite(args.seconds) or args.seconds < 0:
        parser.error("--seconds must be nonnegative and finite")
    if not (0 <= args.duplicate_rate <= 1 and 0 <= args.late_rate <= 1):
        parser.error("duplicate and late rates must be between 0 and 1")
    if not 0 <= args.late_min <= args.late_max:
        parser.error("late bounds must satisfy 0 <= min <= max")
    if args.bad_every < 0 or args.burst_every < 0:
        parser.error("bad and burst intervals must be nonnegative (0 disables them)")
    if args.demo_at and not args.dry_run and args.demo_at > datetime.now(timezone.utc):
        parser.error("a future demo boundary could advance Spark's watermark")
    return args


def publish(messages, args):
    from confluent_kafka import Producer

    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "enable.idempotence": True,
        "linger.ms": 20,
        "delivery.timeout.ms": 15000,
    })
    delivered = 0
    failure = None

    def on_delivery(error, _msg):
        nonlocal delivered, failure
        if error is None:
            delivered += 1
        else:
            failure = error

    try:
        for key, value in messages:
            producer.produce(args.topic, key=key, value=value, on_delivery=on_delivery)
            producer.poll(0)
            if failure is not None:
                break
    except KeyboardInterrupt:
        pass
    finally:
        pending = producer.flush(8)
        print(f"Kafka acknowledged {delivered} messages on {args.topic}", file=sys.stderr)
    if failure is not None or pending:
        raise SystemExit(f"Kafka delivery incomplete: {failure or 'flush timeout'} ({pending} pending)")


def main():
    args = parse_args()
    if args.demo or args.demo_at:
        now = datetime.now(timezone.utc)
        anchor = args.demo_at or now.replace(second=now.second // 10 * 10, microsecond=0)
        print(f"CartZeus demo: --demo-at {anchor:%Y-%m-%dT%H:%M:%SZ}", file=sys.stderr)
        messages = demo_messages(anchor)
    else:
        print(f"CartZeus live: ~{args.rate:g} events/s before injections", file=sys.stderr)
        messages = stream_messages(args)

    signal.signal(signal.SIGTERM, signal.default_int_handler)
    if args.dry_run:
        try:
            for _, value in messages:
                print(value)
        except KeyboardInterrupt:
            return
    else:
        publish(messages, args)


if __name__ == "__main__":
    main()
