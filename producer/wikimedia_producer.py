import json
import logging
import os
import signal
import sys
import time
from typing import Dict, Iterable, Optional, Set

import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError


LOG_FORMAT = "%(asctime)s %(levelname)s %(message)s"
DEFAULT_STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"

running = True


def handle_shutdown(signum, frame):
    global running
    running = False
    logging.info("Received signal %s; shutting down after the current event", signum)


def parse_wiki_filter(raw_value: str) -> Set[str]:
    return {item.strip() for item in raw_value.split(",") if item.strip()}


def extract_json_payload(line: str) -> Optional[Dict]:
    line = line.strip()
    if not line or line.startswith(":"):
        return None

    # Wikimedia can return NDJSON when Accept is application/json. This also
    # keeps the producer compatible with standard SSE "data: {...}" frames.
    if line.startswith("data:"):
        line = line[5:].strip()
    elif line.startswith("event:") or line.startswith("id:"):
        return None

    try:
        return json.loads(line)
    except json.JSONDecodeError:
        logging.debug("Skipping non-JSON stream line: %s", line[:120])
        return None


def stream_lines(stream_url: str, user_agent: str) -> Iterable[str]:
    headers = {
        "Accept": "application/json",
        "User-Agent": user_agent,
    }
    with requests.get(stream_url, headers=headers, stream=True, timeout=(10, 90)) as response:
        response.raise_for_status()
        for line in response.iter_lines(decode_unicode=True):
            if not running:
                break
            if line:
                yield line


def build_producer(bootstrap_servers: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda value: json.dumps(value, separators=(",", ":"), sort_keys=True).encode("utf-8"),
        key_serializer=lambda value: value.encode("utf-8") if value else None,
        acks="all",
        retries=10,
        linger_ms=50,
        request_timeout_ms=30000,
    )


def should_publish(event: Dict, wiki_filter: Set[str]) -> bool:
    if event.get("meta", {}).get("domain") == "canary":
        return False
    if not event.get("meta") or not event.get("wiki"):
        return False
    return not wiki_filter or event.get("wiki") in wiki_filter


def main() -> int:
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format=LOG_FORMAT)
    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    stream_url = os.getenv("STREAM_URL", DEFAULT_STREAM_URL)
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC", "wikimedia.recentchange.raw")
    user_agent = os.getenv("USER_AGENT", "MIU-BigData-FinalProject/1.0")
    max_messages = int(os.getenv("MAX_MESSAGES", "0"))
    wiki_filter = parse_wiki_filter(os.getenv("WIKI_FILTER", ""))

    producer = build_producer(bootstrap_servers)
    logging.info("Publishing Wikimedia recentchange events to Kafka topic %s at %s", topic, bootstrap_servers)
    if wiki_filter:
        logging.info("Filtering to wikis: %s", ", ".join(sorted(wiki_filter)))

    published = 0
    attempts = 0
    backoff_seconds = 2

    while running and (max_messages <= 0 or published < max_messages):
        attempts += 1
        try:
            for raw_line in stream_lines(stream_url, user_agent):
                event = extract_json_payload(raw_line)
                if not event or not should_publish(event, wiki_filter):
                    continue

                key = event.get("wiki") or event.get("server_name") or "unknown"
                future = producer.send(topic, key=key, value=event)
                try:
                    future.get(timeout=20)
                except KafkaError:
                    logging.exception("Kafka publish failed")
                    raise

                published += 1
                if published == 1 or published % 100 == 0:
                    logging.info(
                        "Published %s events; latest wiki=%s type=%s title=%s",
                        f"{published:,}",
                        event.get("wiki"),
                        event.get("type"),
                        str(event.get("title", ""))[:80],
                    )

                if max_messages > 0 and published >= max_messages:
                    break

            backoff_seconds = 2
        except Exception as exc:
            if not running:
                break
            logging.warning(
                "Stream attempt %d failed after %s published events: %s",
                attempts,
                f"{published:,}",
                exc,
            )
            logging.info("Reconnecting in %d seconds", backoff_seconds)
            time.sleep(backoff_seconds)
            backoff_seconds = min(backoff_seconds * 2, 60)

    producer.flush(timeout=30)
    producer.close(timeout=30)
    logging.info("Producer stopped after publishing %s events", f"{published:,}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
