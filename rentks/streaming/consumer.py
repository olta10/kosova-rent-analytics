"""Consumer Kafka: përpunim i vazhdueshëm (stream processing) i shpalljeve.

Për çdo mesazh nga `listings.raw`:
  JSON -> validim (ListingIn) -> futje idempotente në DB
  të pavlefshmit -> tabela rejected_records + topic-u `listings.rejected` (dead-letter)

Offset-i konfirmohet (commit) VETËM pasi DB-ja të jetë ruajtur me sukses
(at-least-once). Dublikatat që vijnë nga ri-dërgimi bllokohen nga çelësi unik
(source, external_id), prandaj rezultati në DB është i saktë edhe pas rinisjes.

Ekzekutimi:  python -m rentks.streaming.consumer
"""

from __future__ import annotations

import json
import logging
import signal
from datetime import datetime

from pydantic import ValidationError
from sqlalchemy.orm import Session

from rentks.config import get_settings
from rentks.db import init_db, session_scope
from rentks.loader import insert_listing, record_rejected, record_run
from rentks.validation import ListingIn, first_error

log = logging.getLogger("rentks.consumer")


def process_message(session: Session, raw: bytes | str) -> tuple[str, str | None]:
    """Përpunon një mesazh. Kthen (statusi, arsyeja): inserted | duplicate | rejected."""
    try:
        payload = json.loads(raw)
        if not isinstance(payload, dict):
            raise ValueError("mesazhi duhet të jetë objekt JSON")
    except (ValueError, UnicodeDecodeError) as exc:
        reason = f"JSON i pavlefshëm: {exc}"[:255]
        record_rejected(session, "stream", raw if isinstance(raw, str) else raw.decode("utf-8", "replace"), reason)
        return "rejected", reason
    try:
        item = ListingIn.model_validate(payload)
    except ValidationError as exc:
        reason = first_error(exc)
        record_rejected(session, "stream", payload, reason)
        return "rejected", reason
    return ("inserted", None) if insert_listing(session, item) else ("duplicate", None)


def main() -> None:
    from confluent_kafka import Consumer, KafkaError, Producer

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = get_settings()
    init_db()
    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "group.id": settings.kafka_group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    dlq = Producer({"bootstrap.servers": settings.kafka_bootstrap})
    consumer.subscribe([settings.kafka_topic_raw])

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    counts = {"rows_read": 0, "rows_inserted": 0, "rows_duplicate": 0, "rows_rejected": 0}
    window_start = datetime.now()
    log.info("Duke dëgjuar topic-un %s në %s", settings.kafka_topic_raw, settings.kafka_bootstrap)

    def flush_window():
        nonlocal counts, window_start
        if counts["rows_read"]:
            with session_scope() as s:
                record_run(s, "stream-kafka", window_start,
                           rows_valid=counts["rows_inserted"] + counts["rows_duplicate"], **counts)
            log.info("Dritarja e stream-it: %s", counts)
        counts = dict.fromkeys(counts, 0)
        window_start = datetime.now()

    try:
        while running:
            msgs = consumer.consume(num_messages=100, timeout=1.0)
            for msg in msgs:
                if msg.error():
                    code = msg.error().code()
                    if code == KafkaError.UNKNOWN_TOPIC_OR_PART:
                        log.warning("Topic-u ende nuk ekziston; krijohet kur producer-i dërgon mesazhin e parë")
                    elif code != KafkaError._PARTITION_EOF:
                        log.error("Gabim nga Kafka: %s", msg.error())
                    continue
                with session_scope() as s:
                    status, reason = process_message(s, msg.value())
                counts["rows_read"] += 1
                counts[{"inserted": "rows_inserted", "duplicate": "rows_duplicate",
                        "rejected": "rows_rejected"}[status]] += 1
                if status == "rejected":
                    dlq.produce(settings.kafka_topic_rejected, key=msg.key(), value=msg.value(),
                                headers={"reason": (reason or "").encode("utf-8")})
                consumer.commit(message=msg, asynchronous=False)
            dlq.poll(0)
            if (datetime.now() - window_start).total_seconds() >= 60:
                flush_window()
    finally:
        flush_window()
        dlq.flush(5)
        consumer.close()


if __name__ == "__main__":
    main()
