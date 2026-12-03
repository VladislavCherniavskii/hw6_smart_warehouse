"""Kafka state consumer, DLQ publisher, Prometheus metrics and health endpoint."""

from __future__ import annotations

import base64
import json
import logging
import os
import signal
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from cassandra import DriverException
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from common.domain import EventValidationError, normalize_event
from common.schema import SchemaRegistryClient
from consumer.cassandra_store import CassandraStore

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("warehouse-consumer")

TOPIC = os.getenv("KAFKA_TOPIC", "warehouse-events")
DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "warehouse-events-dlq")
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "warehouse-state-consumer")
METRICS_PORT = int(os.getenv("METRICS_PORT", "9100"))

EVENTS_PROCESSED = Counter(
    "events_processed_total", "Successfully handled warehouse events", ["event_type"]
)
PROCESSING_DURATION = Histogram(
    "event_processing_duration_seconds",
    "Time spent validating and applying one event",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)
CASSANDRA_WRITE_ERRORS = Counter(
    "cassandra_write_errors_total", "Errors raised by Cassandra operations"
)
CONSUMER_LAG = Gauge(
    "consumer_lag", "Consumer lag in messages for each topic partition", ["partition"]
)


class HealthState:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.kafka = False
        self.cassandra = False

    def update(self, kafka: bool | None = None, cassandra: bool | None = None) -> None:
        with self._lock:
            if kafka is not None:
                self.kafka = kafka
            if cassandra is not None:
                self.cassandra = cassandra

    def snapshot(self) -> dict[str, bool]:
        with self._lock:
            return {"kafka": self.kafka, "cassandra": self.cassandra}


class EndpointHandler(BaseHTTPRequestHandler):
    health_state: HealthState

    def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        if self.path == "/health":
            dependencies = self.health_state.snapshot()
            healthy = all(dependencies.values())
            body = json.dumps(
                {
                    "status": "ok" if healthy else "unavailable",
                    "dependencies": dependencies,
                }
            ).encode("utf-8")
            self.send_response(200 if healthy else 503)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if self.path == "/metrics":
            body = generate_latest()
            self.send_response(200)
            self.send_header("Content-Type", CONTENT_TYPE_LATEST)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        self.send_response(404)
        self.end_headers()

    def log_message(self, format_string: str, *args: Any) -> None:
        logger.debug("metrics-http: " + format_string, *args)


def start_http_server(health_state: HealthState) -> ThreadingHTTPServer:
    handler = type("WarehouseEndpointHandler", (EndpointHandler,), {"health_state": health_state})
    server = ThreadingHTTPServer(("0.0.0.0", METRICS_PORT), handler)
    thread = threading.Thread(target=server.serve_forever, name="metrics-http", daemon=True)
    thread.start()
    logger.info("Health and metrics endpoint listening on :%s", METRICS_PORT)
    return server


def _error_code(error: Exception) -> str:
    if isinstance(error, EventValidationError):
        return "VALIDATION_ERROR"
    if isinstance(error, DriverException):
        return "CASSANDRA_ERROR"
    if isinstance(error, SchemaError):
        return "DESERIALIZATION_ERROR"
    return "PROCESSING_ERROR"


class SchemaError(Exception):
    pass


class WarehouseConsumer:
    def __init__(self) -> None:
        self.kafka_config = {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": GROUP_ID,
            "client.id": "warehouse-state-consumer",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
            "max.poll.interval.ms": 300000,
            "session.timeout.ms": 45000,
        }
        self.consumer = Consumer(self.kafka_config)
        self.admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
        self.dlq_producer = Producer(
            {
                "bootstrap.servers": BOOTSTRAP_SERVERS,
                "client.id": "warehouse-dlq-producer",
                "acks": "all",
                "enable.idempotence": True,
                "message.timeout.ms": 15000,
            }
        )
        self.registry = SchemaRegistryClient()
        self.store = CassandraStore()
        self.health_state = HealthState()
        self.running = True
        self._last_health_check = 0.0
        self._last_lag_check = 0.0
        self.http_server = start_http_server(self.health_state)

    def _probe_dependencies(self) -> None:
        kafka_ok = False
        cassandra_ok = False
        try:
            metadata = self.admin.list_topics(timeout=3)
            kafka_ok = TOPIC in metadata.topics
        except Exception as exc:
            logger.warning("Kafka health probe failed: %s", exc)
        try:
            cassandra_ok = self.store.health_check()
        except Exception as exc:
            logger.warning("Cassandra health probe failed: %s", exc)
        self.health_state.update(kafka=kafka_ok, cassandra=cassandra_ok)

    def _refresh_lag(self) -> None:
        try:
            metadata = self.admin.list_topics(topic=TOPIC, timeout=3)
            topic_metadata = metadata.topics.get(TOPIC)
            if topic_metadata is None:
                return
            partitions = [TopicPartition(TOPIC, partition_id) for partition_id in topic_metadata.partitions]
            committed = self.consumer.committed(partitions, timeout=3)
            committed_by_partition = {item.partition: item.offset for item in committed}
            for partition in partitions:
                _, high = self.consumer.get_watermark_offsets(partition, timeout=3, cached=False)
                committed_offset = committed_by_partition.get(partition.partition, 0)
                if committed_offset < 0:
                    committed_offset = 0
                CONSUMER_LAG.labels(partition=str(partition.partition)).set(
                    max(0, high - committed_offset)
                )
        except Exception as exc:
            logger.debug("Could not refresh consumer lag: %s", exc)

    def _publish_dlq(
        self,
        message: Any,
        original_event: dict[str, Any] | None,
        error: Exception,
    ) -> bool:
        raw_value = message.value() or b""
        payload: dict[str, Any] = {
            "original_event": original_event
            if original_event is not None
            else {
                "format": "confluent-avro",
                "raw_payload_base64": base64.b64encode(raw_value).decode("ascii"),
            },
            "error_reason": str(error),
            "error_code": _error_code(error),
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "kafka_metadata": {
                "topic": message.topic(),
                "partition": message.partition(),
                "offset": message.offset(),
                "key": message.key().decode("utf-8", errors="replace") if message.key() else None,
            },
        }
        delivered: list[Exception | None] = []

        def on_delivery(err: Exception | None, _msg: Any) -> None:
            delivered.append(err)

        try:
            self.dlq_producer.produce(
                DLQ_TOPIC,
                key=message.key(),
                value=json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8"),
                callback=on_delivery,
            )
            remaining = self.dlq_producer.flush(15)
            if remaining != 0 or not delivered or delivered[0] is not None:
                logger.error("DLQ delivery failed; original offset will not be committed")
                return False
            logger.warning(
                "Sent failed event to DLQ topic=%s partition=%s offset=%s error=%s",
                message.topic(),
                message.partition(),
                message.offset(),
                error,
            )
            return True
        except Exception:
            logger.exception("Could not publish event to DLQ")
            return False

    def _commit(self, message: Any) -> None:
        self.consumer.commit(message=message, asynchronous=False)

    def _handle_message(self, message: Any) -> None:
        event: dict[str, Any] | None = None
        event_type = "UNKNOWN"
        started = time.monotonic()
        try:
            payload = message.value()
            if payload is None:
                raise SchemaError("Kafka message value is empty")
            try:
                decoded, schema_version = self.registry.decode(payload)
            except Exception as exc:
                raise SchemaError(str(exc)) from exc
            event = decoded
            event_type = str(event.get("event_type", "UNKNOWN")).upper()
            normalized = normalize_event(event)
            event_type = normalized["event_type"]
            result = self.store.apply_event(normalized)
        except Exception as exc:
            PROCESSING_DURATION.observe(time.monotonic() - started)
            if isinstance(exc, DriverException):
                CASSANDRA_WRITE_ERRORS.inc()
            logger.exception(
                "Event processing failed event_type=%s topic=%s partition=%s offset=%s",
                event_type,
                message.topic(),
                message.partition(),
                message.offset(),
            )
            if self._publish_dlq(message, event, exc):
                try:
                    self._commit(message)
                except Exception:
                    logger.exception("DLQ was delivered but Kafka offset commit failed")
                    self.consumer.seek(
                        TopicPartition(message.topic(), message.partition(), message.offset())
                    )
            else:
                # Do not commit this offset. Rewind so a failed DLQ write cannot lose the event.
                self.consumer.seek(
                    TopicPartition(message.topic(), message.partition(), message.offset())
                )
                time.sleep(1)
            return

        elapsed = time.monotonic() - started
        PROCESSING_DURATION.observe(elapsed)
        EVENTS_PROCESSED.labels(event_type=event_type).inc()
        logger.info(
            "Processed event_id=%s event_type=%s schema_version=V%s result=%s "
            "topic=%s partition=%s offset=%s duration_seconds=%.6f",
            normalized["event_id"],
            event_type,
            schema_version,
            result,
            message.topic(),
            message.partition(),
            message.offset(),
            elapsed,
        )
        try:
            self._commit(message)
        except Exception:
            # State is already durable. Leave the offset uncommitted; idempotency handles replay.
            logger.exception("Kafka offset commit failed after successful Cassandra write")
            self.consumer.seek(
                TopicPartition(message.topic(), message.partition(), message.offset())
            )

    def run(self) -> None:
        self.consumer.subscribe([TOPIC])
        logger.info(
            "Consumer started topic=%s group_id=%s bootstrap_servers=%s",
            TOPIC,
            GROUP_ID,
            BOOTSTRAP_SERVERS,
        )
        try:
            while self.running:
                message = self.consumer.poll(1.0)
                now = time.monotonic()
                if now - self._last_health_check >= 5:
                    self._probe_dependencies()
                    self._last_health_check = now
                if now - self._last_lag_check >= 5:
                    self._refresh_lag()
                    self._last_lag_check = now
                if message is None:
                    continue
                if message.error():
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error("Kafka consumer error: %s", message.error())
                    continue
                self._handle_message(message)
        except KafkaException:
            logger.exception("Kafka consumer stopped after a Kafka exception")
            raise
        finally:
            self.close()

    def close(self) -> None:
        self.running = False
        try:
            self.consumer.close()
        except Exception:
            logger.exception("Error while closing Kafka consumer")
        try:
            self.dlq_producer.flush(10)
        except Exception:
            logger.exception("Error while flushing DLQ producer")
        try:
            self.store.close()
        except Exception:
            logger.exception("Error while closing Cassandra session")
        try:
            self.http_server.shutdown()
            self.http_server.server_close()
        except Exception:
            pass
        logger.info("Warehouse consumer stopped")


def main() -> None:
    app = WarehouseConsumer()

    def stop(_signum: int, _frame: Any) -> None:
        app.running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    app.run()


if __name__ == "__main__":
    main()
