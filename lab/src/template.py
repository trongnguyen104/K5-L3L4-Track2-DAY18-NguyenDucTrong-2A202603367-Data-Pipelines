"""LAB 18 Starter Template — Day 18: Data Pipelines (LogiX-VN Zero-Key Edition).

Complete the 7 numbered TODO functions across the 5 Core Milestones:
- Milestone 1 (Core): run_delete_visibility_drill
- Milestone 2 (Core): write_order_and_outbox_atomic, route_outbox_event
- Milestone 3 (Core — Primary Grading Proof): consume_batch_with_sink, run_crash_and_replay_proof
- Milestone 4 (Core): run_slot_hygiene_drill
- Milestone 5 (Core): check_schema_evolution_backward

Run smoke test anytime:
    python lab/src/template.py
"""

from __future__ import annotations
import time
import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from pipeline_engine import (
    CodSinkTable,
    KafkaMessage,
    LocalKafkaBroker,
    LocalSchemaRegistry,
    SimulatedCrashError,
    SourceDatabase,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


# =============================================================================
# MILESTONE 1 (Core · 15m): Delete Visibility — Batch vs. Log-Based CDC
# =============================================================================
def run_delete_visibility_drill(
    seed_path: Optional[Path] = None,
    delete_shipment_id: str = "LX-DEL-001",
    hop_shipment_id: str = "LX-HOP-001",
) -> Dict[str, Any]:
    """TODO 1: Demonstrate that nightly batch misses hard-delete & intermediate states,
    while log-based CDC emits intermediate updates, delete event (op='d'), and tombstone (value=None).

    Expected return keys:
        - batch_shipment_ids: List[str]
        - batch_saw_delete: bool  (should be False)
        - batch_saw_intermediate_failed: bool  (should be False)
        - cdc_delete_events: List[Dict[str, Any]]  (events with op == 'd' for delete_shipment_id)
        - tombstone_events: List[Dict[str, Any]]  (events with key == delete_shipment_id and value is None)
        - cdc_hop_statuses: List[str]  (ordered statuses captured in WAL for hop_shipment_id)
    """
    # TODO 1: Implement Milestone 1 using SourceDatabase:
    # 1. Load seed shipments from seed_path (default: RAW_DATA_DIR / "logix_shipments_seed.json")
    # 2. Create replication slot "logix_m1_slot" at start_lsn=0
    # 3. Insert all seed shipments
    # 4. Update hop_shipment_id: IN_TRANSIT -> DELIVERY_FAILED -> COD_COLLECTED
    # 5. Hard-delete delete_shipment_id
    # 6. Compare extract_nightly_batch() vs. read_cdc_events("logix_m1_slot", include_tombstones=True)
    """Demonstrate delete visibility and intermediate states in CDC vs Batch."""

    # 1. Load seed shipments
    source_path = seed_path or (RAW_DATA_DIR / "logix_shipments_seed.json")
    with open(source_path, "r", encoding="utf-8") as f:
        shipments = json.load(f)

    # 2. Initialize database and replication slot
    db = SourceDatabase()
    db.create_replication_slot("logix_m1_slot", start_lsn=0)

    # 3. Insert all seed shipments
    for shipment in shipments:
        db.insert_shipment(shipment)

    # 4. Update shipment through intermediate states
    db.update_shipment_status(hop_shipment_id, "IN_TRANSIT", updated_at_ms=1764658000000)
    db.update_shipment_status(hop_shipment_id, "DELIVERY_FAILED", updated_at_ms=1764658100000)
    db.update_shipment_status(hop_shipment_id, "COD_COLLECTED", updated_at_ms=1764658200000)

    # 5. Hard-delete shipment
    db.hard_delete_shipment(delete_shipment_id, deleted_at_ms=1764658300000)

    # 6. Extract nightly batch (current state only)
    batch_rows = db.extract_nightly_batch()
    batch_shipment_ids = [row["shipment_id"] for row in batch_rows]
    batch_saw_delete = (delete_shipment_id in batch_shipment_ids)
    batch_saw_intermediate_failed = any(
        row["shipment_id"] == hop_shipment_id
        and row["status"] == "DELIVERY_FAILED"
        for row in batch_rows
    )

    # 7. Read CDC events including tombstones
    cdc_events = db.read_cdc_events("logix_m1_slot", include_tombstones=True)

    cdc_delete_events = []
    tombstone_events = []
    cdc_hop_statuses = []

    for event in cdc_events:
        value = event.get("value")

        # IMPORTANT: Check tombstone before accessing payload.
        if value is None:
            if event.get("key") == delete_shipment_id:
                tombstone_events.append(event)
            continue

        # Collect hard-delete events (op='d')
        if (event.get("key") == delete_shipment_id and value.get("op") == "d"):
            cdc_delete_events.append(event)

        # Collect ordered status history
        if (event.get("key") == hop_shipment_id and value.get("op") in ("c", "u", "r")):
            after = value.get("after")
            if after is not None:
                cdc_hop_statuses.append(after["status"])

    # 8. Return comparison results
    return {
        "batch_shipment_ids": batch_shipment_ids,
        "batch_saw_delete": batch_saw_delete,
        "batch_saw_intermediate_failed": batch_saw_intermediate_failed,
        "cdc_delete_events": cdc_delete_events,
        "tombstone_events": tombstone_events,
        "cdc_hop_statuses": cdc_hop_statuses,
    }


# =============================================================================
# MILESTONE 2 (Core · 20m): Transactional Outbox & Keyed Routing
# =============================================================================
def write_order_and_outbox_atomic(
    db: SourceDatabase,
    order: Dict[str, Any],
    event_id: str,
    event_type: str = "ShipmentCreated",
    fail_after_order: bool = False,
) -> bool:
    """TODO 2: Insert order into `cod_shipments` and outbox record into `outbox_events`
    inside ONE atomic SQLite transaction (`with db.transaction():`).

    If `fail_after_order=True`, raise RuntimeError AFTER inserting the order and BEFORE
    inserting the outbox record so the transaction rolls back BOTH writes.
    Return True on commit.
    """
    # TODO 2: Replace placeholder with atomic transaction implementation.
    """Insert order and outbox event in one atomic transaction."""

    with db.transaction():
        # Ghi dữ liệu nghiệp vụ vào cod_shipments
        db.insert_shipment(order)

        # Tiêm lỗi sau khi ghi order, trước khi ghi outbox
        if fail_after_order:
            raise RuntimeError("Simulated failure after order insert")

        # Tạo sự kiện Outbox
        outbox_event = {
            "id": event_id,
            "aggregatetype": "Shipment",
            "aggregateid": order["shipment_id"],
            "type": event_type,
            "payload": order,
            "created_at_ms": order.get("updated_at_ms") or int(time.time() * 1000),
        }

        # Ghi sự kiện vào outbox_events
        db.insert_outbox_event(outbox_event)

    return True


def route_outbox_event(
    broker: LocalKafkaBroker,
    outbox_record: Dict[str, Any],
    topic_prefix: str = "logix",
) -> KafkaMessage:
    """TODO 3: Simulate Debezium Outbox Event Router SMT.

    Routing rules:
        - Destination topic: f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
        - Kafka message key: outbox_record["aggregateid"] (guarantees per-shipment partition ordering)
        - Kafka message value: parsed JSON dict from outbox_record["payload"]
        - Headers: {"event_id": outbox_record["id"], "event_type": outbox_record["type"]}
    """
    # TODO 3: Replace placeholder with broker.produce(...) call using Outbox Event Router rules.
    """Route an Outbox event to Kafka using Debezium Outbox Event Router rules."""

    # Xác định topic theo loại aggregate
    topic = (
        f"{topic_prefix}.outbox.event."
        f"{outbox_record['aggregatetype']}"
    )

    # Parse payload JSON thành dictionary
    payload = outbox_record["payload"]
    if isinstance(payload, str):
        payload = json.loads(payload)

    # Kafka headers
    headers = {
        "event_id": outbox_record["id"],
        "event_type": outbox_record["type"],
    }

    # Publish message với aggregateid làm key
    return broker.produce(
        topic,
        key=outbox_record["aggregateid"],
        value=payload,
        headers=headers,
    )

# =============================================================================
# MILESTONE 3 (Core · 30m — Primary Grading Proof): Crash-and-Replay Proof
# =============================================================================
def consume_batch_with_sink(
    broker: LocalKafkaBroker,
    topic: str,
    group_id: str,
    sink: CodSinkTable,
    crash_after_n: Optional[int] = None,
) -> int:
    """TODO 4: Consume uncommitted messages from `broker` (in LSN order via `poll_ordered_by_lsn`)
    and apply them to `sink` using at-least-once semantics (write sink BEFORE committing offset).

    Requirements:
        1. Safely skip tombstone records (`msg.value is None`).
        2. For sink.mode == 'merge':
           - op in ('c', 'u', 'r'): call sink.upsert_shipment(...) using `after` fields + `lsn`
           - op == 'd': call sink.delete_shipment(shipment_id, lsn)
        3. For sink.mode == 'append':
           - op in ('c', 'u', 'r'): call sink.append_shipment(...) using `after` fields + `lsn`
           - op == 'd': ignore (append-only sink cannot delete existing rows)
        4. If `crash_after_n` is set and processed_count == crash_after_n:
           raise SimulatedCrashError(...) BEFORE committing offsets!
        5. After the batch completes without crashing, commit the next offset (`msg.offset + 1`)
           for every touched partition.
        6. Return number of processed messages.
    """
    # TODO 4: Replace placeholder with at-least-once consumer loop.
    """Consume messages with at-least-once delivery semantics."""

    messages = broker.poll_ordered_by_lsn(topic, group_id)
    processed_count = 0
    touched_partitions = {}

    for msg in messages:
        value = msg.value

        # Bỏ qua tombstone
        if value is not None:
            op = value.get("op")
            lsn = int(value.get("lsn", 0))
            after = value.get("after")
            if op in ("c", "u", "r") and after is not None:
                shipment_id = after["shipment_id"]
                depot_id = after["depot_id"]
                cod_amount_vnd = int(after["cod_amount_vnd"])
                status = after["status"]
                if sink.mode == "merge":
                    sink.upsert_shipment(shipment_id, depot_id, cod_amount_vnd, status, lsn,)
                elif sink.mode == "append":
                    sink.append_shipment(shipment_id, depot_id, cod_amount_vnd, status, lsn,)

            elif op == "d" and sink.mode == "merge":
                before = value.get("before") or {}
                shipment_id = before.get("shipment_id", msg.key)
                sink.delete_shipment(shipment_id, lsn)

        processed_count += 1

        # Lưu offset tiếp theo cho từng partition
        touched_partitions[msg.partition] = msg.offset + 1

        # Mô phỏng crash sau khi ghi sink nhưng trước khi commit offset
        if (crash_after_n is not None and processed_count == crash_after_n):
            raise SimulatedCrashError(f"Simulated crash after processing {processed_count} messages")

    # Chỉ commit offset sau khi xử lý xong toàn bộ batch
    for partition, next_offset in touched_partitions.items():
        broker.commit_offset(topic, group_id, partition, next_offset,)

    return processed_count


def run_crash_and_replay_proof(
    events_path: Optional[Path] = None,
    crash_after_n: int = 4,
) -> Dict[str, Any]:
    """TODO 5: Run the primary LAB 18 grading proof on `raw-data/logix_cod_events.jsonl`:
    1. Golden Run (Merge Sink, no crash) -> golden_count, golden_total_cod_vnd, golden_sha256
    2. Crash-and-Replay on Merge Sink (crash after `crash_after_n` msgs before offset commit,
       catch SimulatedCrashError, then replay from prior uncommitted offsets) -> merge_* metrics
    3. Append WITHOUT crash -> append_baseline_* control metrics
    4. Crash-and-Replay on Append Sink -> append_* metrics and replay_extra_rows

    Expected return keys:
        - golden_count: int
        - golden_total_cod_vnd: int
        - golden_sha256: str
        - merge_count: int
        - merge_total_cod_vnd: int
        - merge_sha256: str
        - merge_matches_golden: bool
        - append_count: int
        - append_total_cod_vnd: int
        - append_sha256: str
        - append_corrupted: bool
        - append_baseline_count: int (same append workload, no crash)
        - append_baseline_total_cod_vnd: int
        - append_baseline_sha256: str
        - replay_extra_rows: int (append_count - append_baseline_count)
    """
    # TODO 5: Implement Golden Run vs. Merge Crash-Replay vs. Append Crash-Replay.
    """Compare Merge and Append sinks under normal processing and replay."""

    if events_path is None:
        events_path = RAW_DATA_DIR / "logix_cod_events.jsonl"

    # Đọc JSONL: mỗi dòng là một Kafka event.
    events = []
    with Path(events_path).open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                events.append(json.loads(line))

    topic = "logix.cod_shipments"

    # Đưa toàn bộ event vào broker.
    def create_broker():
        broker = LocalKafkaBroker()
        broker.create_topic(topic)
        for event in events:
            broker.produce(topic, key=str(event["key"]), value=event["value"],)

        return broker

    # ---------------------------------------------------------
    # 1. Golden Run: Merge Sink, không xảy ra crash.
    # ---------------------------------------------------------
    golden_broker = create_broker()
    golden_sink = CodSinkTable(mode="merge")

    consume_batch_with_sink(golden_broker, topic, "golden-group", golden_sink)

    golden_count = golden_sink.row_count()
    golden_total = golden_sink.total_cod_vnd()
    golden_sha = golden_sink.sha256_checksum()

    # ---------------------------------------------------------
    # 2. Merge Sink: Crash sau N message rồi replay.
    # ---------------------------------------------------------
    merge_broker = create_broker()
    merge_sink = CodSinkTable(mode="merge")
    merge_group = "merge-replay-group"

    try:
        consume_batch_with_sink(merge_broker, topic, merge_group, merge_sink, crash_after_n=crash_after_n,)
    except SimulatedCrashError:
        pass

    # Replay vì offset chưa được commit.
    consume_batch_with_sink(merge_broker, topic, merge_group, merge_sink)

    merge_count = merge_sink.row_count()
    merge_total = merge_sink.total_cod_vnd()
    merge_sha = merge_sink.sha256_checksum()

    merge_matches_golden = (
        merge_count == golden_count
        and merge_total == golden_total
        and merge_sha == golden_sha
    )

    # ---------------------------------------------------------
    # 3. Append Sink: Chạy bình thường, không crash.
    # ---------------------------------------------------------
    append_baseline_broker = create_broker()
    append_baseline_sink = CodSinkTable(mode="append")

    consume_batch_with_sink(
        append_baseline_broker,
        topic,
        "append-baseline-group",
        append_baseline_sink,
    )

    append_baseline_count = append_baseline_sink.row_count()
    append_baseline_total = append_baseline_sink.total_cod_vnd()
    append_baseline_sha = append_baseline_sink.sha256_checksum()

    # ---------------------------------------------------------
    # 4. Append Sink: Crash sau N message rồi replay.
    # ---------------------------------------------------------
    append_broker = create_broker()
    append_sink = CodSinkTable(mode="append")
    append_group = "append-replay-group"

    try:
        consume_batch_with_sink(
            append_broker,
            topic,
            append_group,
            append_sink,
            crash_after_n=crash_after_n,
        )
    except SimulatedCrashError:
        pass

    # Replay toàn bộ message chưa commit.
    consume_batch_with_sink(append_broker, topic, append_group, append_sink)

    append_count = append_sink.row_count()
    append_total = append_sink.total_cod_vnd()
    append_sha = append_sink.sha256_checksum()

    replay_extra_rows = append_count - append_baseline_count

    append_corrupted = (
        append_count != append_baseline_count
        or append_total != append_baseline_total
        or append_sha != append_baseline_sha
    )

    return {
        "golden_count": golden_count,
        "golden_total_cod_vnd": golden_total,
        "golden_sha256": golden_sha,
        "merge_count": merge_count,
        "merge_total_cod_vnd": merge_total,
        "merge_sha256": merge_sha,
        "merge_matches_golden": merge_matches_golden,
        "append_count": append_count,
        "append_total_cod_vnd": append_total,
        "append_sha256": append_sha,
        "append_corrupted": append_corrupted,
        "append_baseline_count": append_baseline_count,
        "append_baseline_total_cod_vnd": append_baseline_total,
        "append_baseline_sha256": append_baseline_sha,
        "replay_extra_rows": replay_extra_rows,
    }



# =============================================================================
# MILESTONE 4 (Core · 15m): Replication Slot Hygiene Drill
# =============================================================================
def run_slot_hygiene_drill(
    wal_alert_threshold_bytes: int = 32768,
    noise_writes: int = 12,
) -> Dict[str, Any]:
    """TODO 6: Simulate stopped connector -> WAL retention alert -> recovery via heartbeat & drop slot.

    Steps:
        1. Create SourceDatabase and replication slot "logix_cod_slot" at LSN 0.
        2. Pause connector (`pause_connector`), then generate non-CDC WAL load (`write_noise_events`).
        3. Measure `lag_while_paused_bytes` and check `alert_triggered = lag_while_paused_bytes > wal_alert_threshold_bytes`.
        4. Recovery A (Heartbeat): `resume_connector` -> `emit_heartbeat` -> measure `lag_after_heartbeat_bytes`.
        5. Recovery B (Long-term stop): `drop_replication_slot` -> `reclaim_wal` -> measure `retained_wal_after_drop_bytes`.
    """
    # TODO 6: Replace placeholder with Slot Hygiene drill implementation.
    """Simulate stopped connector -> WAL retention alert -> recovery."""

    # 1. Create database and replication slot at LSN 0
    db = SourceDatabase()
    slot_name = "logix_cod_slot"
    db.create_replication_slot(slot_name, start_lsn=0)

    # 2. Pause connector and generate WAL load
    db.pause_connector(slot_name)
    db.write_noise_events(noise_writes)

    # 3. Measure WAL lag and check alert
    lag_while_paused_bytes = db.get_slot_lag_bytes(slot_name)
    alert_triggered = (lag_while_paused_bytes > wal_alert_threshold_bytes)

    # 4. Recovery A: Resume connector and emit heartbeat
    db.resume_connector(slot_name)
    db.emit_heartbeat(slot_name)
    lag_after_heartbeat_bytes = db.get_slot_lag_bytes(slot_name)

    # 5. Recovery B: Drop slot and reclaim retained WAL
    db.drop_replication_slot(slot_name)
    db.reclaim_wal()
    retained_wal_after_drop_bytes = db.total_retained_wal_bytes()

    return {
        "lag_while_paused_bytes": lag_while_paused_bytes,
        "alert_triggered": alert_triggered,
        "lag_after_heartbeat_bytes": lag_after_heartbeat_bytes,
        "retained_wal_after_drop_bytes": retained_wal_after_drop_bytes,
    }



# =============================================================================
# MILESTONE 5 (Core · 15m): Schema Evolution Compatibility Check (BACKWARD)
# =============================================================================
def check_schema_evolution_backward(
    registry: LocalSchemaRegistry,
    subject: str,
    candidate_schema: Dict[str, Any],
) -> Dict[str, Any]:
    """TODO 7: Validate `candidate_schema` against the latest registered schema under BACKWARD compatibility.

    BACKWARD rules (new consumer reading old producer data):
        - If no previous schema exists for `subject`: compatible=True, register and return.
        - Adding a new field WITH a `"default"` key (or `required=False` with default): ALLOWED.
        - Adding a new field WITHOUT `"default"` when `required=True`: BREAKING (reject).
        - Changing an existing field's `"type"`: BREAKING (reject).
        - If compatible, register via `registry.register_raw(subject, candidate_schema)`.

    Expected return keys:
        - compatible: bool
        - registered_version: Optional[int]
        - breaking_fields: List[str]
        - reasons: List[str]
    """
    # TODO 7: Implement BACKWARD compatibility check.
    """Validate candidate schema against the latest schema using simplified BACKWARD rules."""

    latest_schema = registry.get_latest_schema(subject)

    # No previous schema: accept and register as version 1
    if latest_schema is None:
        version = registry.register_raw(subject, candidate_schema)
        return {
            "compatible": True,
            "registered_version": version,
            "breaking_fields": [],
            "reasons": [],
        }

    old_fields = {field["name"]: field for field in latest_schema.get("fields", [])}
    new_fields = {field["name"]: field for field in candidate_schema.get("fields", [])}

    breaking_fields = []
    reasons = []

    # Check existing fields for type changes
    for field_name, old_field in old_fields.items():
        new_field = new_fields.get(field_name)
        if new_field is not None:
            if old_field.get("type") != new_field.get("type"):
                breaking_fields.append(field_name)
                reasons.append(
                    f"Field '{field_name}' changed type from "
                    f"'{old_field.get('type')}' to '{new_field.get('type')}'"
                )

    # Check newly added fields
    for field_name, new_field in new_fields.items():
        if field_name not in old_fields:
            has_default = "default" in new_field
            required = new_field.get("required", True)
            if required and not has_default:
                breaking_fields.append(field_name)
                reasons.append(f"New required field '{field_name}' has no default")

    # Reject breaking schemas without increasing the version
    if breaking_fields:
        return {
            "compatible": False,
            "registered_version": None,
            "breaking_fields": breaking_fields,
            "reasons": reasons,
        }

    # Compatible schema: register and increase version
    version = registry.register_raw(subject, candidate_schema)

    return {
        "compatible": True,
        "registered_version": version,
        "breaking_fields": [],
        "reasons": [],
    }



def main() -> None:
    """Smoke runner so the starter executes cleanly out of the box (Gate G7)."""
    print("=== LAB 18 Smoke Run (Starter Template) ===")
    m1 = run_delete_visibility_drill()
    print(f"[M1 Delete Visibility]  batch_saw_delete={m1['batch_saw_delete']} | tombstones={len(m1['tombstone_events'])}")

    db = SourceDatabase()
    m2_ok = write_order_and_outbox_atomic(
        db,
        {"shipment_id": "LX-SMOKE-1", "depot_id": "HN-CG", "cod_amount_vnd": 100000, "status": "CREATED"},
        event_id="evt-smoke-1",
    )
    print(f"[M2 Outbox Atomic]      committed={m2_ok}")

    m3 = run_crash_and_replay_proof()
    print(
        f"[M3 Crash & Replay]     merge_matches_golden={m3['merge_matches_golden']} "
        f"| append_corrupted={m3['append_corrupted']}"
    )

    m4 = run_slot_hygiene_drill()
    print(
        f"[M4 Slot Hygiene]       alert_triggered={m4['alert_triggered']} "
        f"| lag_after_hb={m4['lag_after_heartbeat_bytes']}"
    )

    schema_file = RAW_DATA_DIR / "schema_versions.json"
    if schema_file.exists():
        schemas = json.loads(schema_file.read_text(encoding="utf-8"))
        reg = LocalSchemaRegistry(compatibility="BACKWARD")
        r1 = check_schema_evolution_backward(reg, schemas["subject"], schemas["v1_baseline"])
        print(f"[M5 Schema BACKWARD]    v1_compatible={r1['compatible']}")
    print("Starter template ran cleanly without crashing. Now complete TODO 1-7!")


if __name__ == "__main__":
    main()
