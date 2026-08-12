"""test_ids — mirrors sdk/go/ids/ids_test.go."""

import uuid

from sentinel_probe_sdk.ids import generate_idempotency_key, generate_request_id


def test_generated_identifiers_are_distinct_uuids():
    seen = set()
    for _ in range(128):
        for identifier in [generate_request_id(), generate_idempotency_key()]:
            parsed = uuid.UUID(identifier)
            assert parsed.version == 4, f"{identifier!r} is UUID version {parsed.version}, want 4"
            assert identifier not in seen, f"duplicate identifier {identifier!r}"
            seen.add(identifier)
