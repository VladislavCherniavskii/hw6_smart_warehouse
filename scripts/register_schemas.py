from __future__ import annotations

import json
import os
import time

import requests

from common.schema import SCHEMA_SUBJECT, SCHEMA_V1, SCHEMA_V2

BASE_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081").rstrip("/")
HEADERS = {"Content-Type": "application/vnd.schemaregistry.v1+json"}


def request_with_retry(method: str, url: str, **kwargs):
    last_error = None
    for attempt in range(60):
        try:
            response = requests.request(method, url, timeout=5, **kwargs)
            response.raise_for_status()
            return response
        except requests.RequestException as exc:
            last_error = exc
            print(f"Waiting for Schema Registry ({attempt + 1}/60): {exc}", flush=True)
            time.sleep(2)
    raise RuntimeError(f"Schema Registry did not become ready: {last_error}")


def register(schema: dict) -> int:
    response = request_with_retry(
        "POST",
        f"{BASE_URL}/subjects/{SCHEMA_SUBJECT}/versions",
        headers=HEADERS,
        json={"schemaType": "AVRO", "schema": json.dumps(schema, separators=(",", ":"))},
    )
    return int(response.json()["id"])


def main() -> None:
    request_with_retry(
        "PUT",
        f"{BASE_URL}/config/{SCHEMA_SUBJECT}",
        headers=HEADERS,
        json={"compatibility": "BACKWARD"},
    )
    v1_id = register(SCHEMA_V1)
    v2_id = register(SCHEMA_V2)
    print(
        f"Registered {SCHEMA_SUBJECT}: V1 id={v1_id}, V2 id={v2_id}; compatibility=BACKWARD",
        flush=True,
    )


if __name__ == "__main__":
    main()
