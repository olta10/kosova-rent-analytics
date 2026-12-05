"""Producer Kafka: simulon shpallje të reja që publikohen në kohë reale.

Çdo shpallje dërgohet si JSON në topic-un `listings.raw`, me çelës external_id
(kështu mesazhet e së njëjtës shpallje shkojnë në të njëjtin partition).

Ekzekutimi:  python -m rentks.streaming.producer --count 200 --rate 5
"""

from __future__ import annotations

import argparse
import json
import random
import time
from datetime import date, timedelta

from confluent_kafka import Producer

from rentks.config import get_settings
from rentks.datagen import dirty, make_listing, to_message


def main() -> None:
    parser = argparse.ArgumentParser(description="Dërgon shpallje sintetike në Kafka")
    parser.add_argument("--count", type=int, default=100, help="sa mesazhe (0 = pa fund)")
    parser.add_argument("--rate", type=float, default=5.0, help="mesazhe në sekondë")
    parser.add_argument("--invalid-share", type=float, default=0.08, help="pjesa e mesazheve të pavlefshme")
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()

    settings = get_settings()
    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap, "acks": "all", "enable.idempotence": True})
    rng = random.Random(args.seed)
    base_id = int(time.time())
    today = date.today()
    delivered = {"ok": 0, "failed": 0}

    def on_delivery(err, _msg):
        delivered["failed" if err else "ok"] += 1

    i = 0
    while args.count == 0 or i < args.count:
        i += 1
        row = make_listing(rng, 0, today - timedelta(days=3), today)
        row["external_id"] = f"S{base_id}-{i}"
        row["source"] = "StreamFeed"
        if rng.random() < args.invalid_share:
            row = dirty(rng, row)
        payload = json.dumps(to_message(row), ensure_ascii=False).encode("utf-8")
        producer.produce(settings.kafka_topic_raw, key=row["external_id"], value=payload, on_delivery=on_delivery)
        producer.poll(0)
        if i % 50 == 0:
            print(f"dërguar {i} mesazhe...")
        time.sleep(1.0 / args.rate if args.rate > 0 else 0)

    producer.flush(10)
    print(f"Përfundoi: {delivered['ok']} të konfirmuara, {delivered['failed']} të dështuara")


if __name__ == "__main__":
    main()
