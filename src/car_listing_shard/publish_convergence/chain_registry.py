"""Append-only batch generation chain ledger and convergence state persistence.

The tables in this module are bookkeeping for the retry-convergence coordinator; the authoritative
pointer lineage still lives in ``active_pointers`` / ``pointer_transitions`` (M4), so every chain
link here corresponds to a real immutable ``shard_generations`` artifact and every pointer switch
still goes through the optimistic-lock state machine.
"""

from __future__ import annotations

import json
import sqlite3
import time
from typing import Any, Iterable

from car_listing_shard.publish_convergence.contracts import ConvergenceDecision


def now_ms() -> int:
    return int(time.time() * 1000)


def create_batch(
    conn: sqlite3.Connection,
    *,
    batch_id: str,
    original_generation_id: str,
    content_fingerprint: str,
    target_batch_seq: int,
    actor: str,
    reason: str,
    request_digest: str,
    ts: int | None = None,
) -> int:
    """Register a new publish batch and return its initial attempt number (1)."""
    ts = ts if ts is not None else now_ms()
    conn.execute(
        """
        INSERT INTO publish_batches (
            batch_id, original_generation_id, content_fingerprint, target_batch_seq,
            status, attempt_count, actor, reason, request_digest,
            created_at_ms, updated_at_ms, converged_at_ms
        ) VALUES (?, ?, ?, ?, 'in_progress', 1, ?, ?, ?, ?, ?, NULL)
        """,
        (
            batch_id,
            original_generation_id,
            content_fingerprint,
            target_batch_seq,
            actor,
            reason,
            request_digest,
            ts,
            ts,
        ),
    )
    return 1


def ensure_batch(
    conn: sqlite3.Connection,
    *,
    batch_id: str,
    original_generation_id: str,
    content_fingerprint: str,
    target_batch_seq: int,
    actor: str,
    reason: str,
    request_digest: str,
    ts: int | None = None,
) -> tuple[dict[str, Any], bool]:
    """Idempotently register a batch; return ``(batch_row, created)``.

    Safe under concurrent first retries: the primary-key conflict is ignored and the existing
    batch (with its stable root G0) is returned.
    """
    ts = ts if ts is not None else now_ms()
    cursor = conn.execute(
        """
        INSERT OR IGNORE INTO publish_batches (
            batch_id, original_generation_id, content_fingerprint, target_batch_seq,
            status, attempt_count, actor, reason, request_digest,
            created_at_ms, updated_at_ms, converged_at_ms
        ) VALUES (?, ?, ?, ?, 'in_progress', 1, ?, ?, ?, ?, ?, NULL)
        """,
        (
            batch_id,
            original_generation_id,
            content_fingerprint,
            target_batch_seq,
            actor,
            reason,
            request_digest,
            ts,
            ts,
        ),
    )
    row = get_batch(conn, batch_id)
    return row, cursor.rowcount > 0


def bump_batch_attempt(
    conn: sqlite3.Connection,
    batch_id: str,
    *,
    status: str = "in_progress",
    ts: int | None = None,
) -> int:
    """Increment the batch attempt counter and return the new attempt number."""
    ts = ts if ts is not None else now_ms()
    conn.execute(
        """
        UPDATE publish_batches
        SET attempt_count = attempt_count + 1, status = ?, updated_at_ms = ?
        WHERE batch_id = ?
        """,
        (status, ts, batch_id),
    )
    row = conn.execute(
        "SELECT attempt_count FROM publish_batches WHERE batch_id = ?",
        (batch_id,),
    ).fetchone()
    return int(row["attempt_count"]) if row is not None else 1


def mark_batch_converged(
    conn: sqlite3.Connection,
    batch_id: str,
    *,
    content_fingerprint: str | None = None,
    ts: int | None = None,
) -> None:
    ts = ts if ts is not None else now_ms()
    if content_fingerprint is not None:
        conn.execute(
            """
            UPDATE publish_batches
            SET status = 'converged', content_fingerprint = ?, updated_at_ms = ?, converged_at_ms = ?
            WHERE batch_id = ?
            """,
            (content_fingerprint, ts, ts, batch_id),
        )
    else:
        conn.execute(
            """
            UPDATE publish_batches
            SET status = 'converged', updated_at_ms = ?, converged_at_ms = ?
            WHERE batch_id = ?
            """,
            (ts, ts, batch_id),
        )


def get_batch(conn: sqlite3.Connection, batch_id: str) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT * FROM publish_batches WHERE batch_id = ?",
        (batch_id,),
    ).fetchone()
    return dict(row) if row is not None else None


def record_attempt(
    conn: sqlite3.Connection,
    *,
    batch_id: str,
    attempt_no: int,
    round_no: int,
    outcome: str,
    decisions: Iterable[ConvergenceDecision] | None = None,
    conflict_detail: str | None = None,
    ts: int | None = None,
) -> int:
    """Append one convergence round diagnostic to ``publish_retry_attempts``."""
    ts = ts if ts is not None else now_ms()
    decisions_json = json.dumps(
        [d.to_dict() for d in (decisions or [])], ensure_ascii=False, sort_keys=True
    )
    cursor = conn.execute(
        """
        INSERT INTO publish_retry_attempts (
            batch_id, attempt_no, round_no, outcome, conflict_detail, decisions_json, created_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (batch_id, attempt_no, round_no, outcome, conflict_detail, decisions_json, ts),
    )
    return int(cursor.lastrowid or 0)


def next_chain_position(conn: sqlite3.Connection, batch_id: str, shard_key: str) -> int:
    row = conn.execute(
        """
        SELECT COALESCE(MAX(position), 0) AS max_pos
        FROM publish_chain_links
        WHERE batch_id = ? AND shard_key = ?
        """,
        (batch_id, shard_key),
    ).fetchone()
    return int(row["max_pos"]) + 1 if row is not None else 1


def insert_chain_link(
    conn: sqlite3.Connection,
    *,
    batch_id: str,
    shard_key: str,
    generation_id: str,
    content_fingerprint: str,
    link_role: str,
    decision: str,
    from_generation_id: str | None,
    pointer_version_before: int,
    pointer_version_after: int,
    manifest_checksum: str,
    ts: int | None = None,
) -> int:
    """Insert a chain link unless this exact batch/shard/generation link already exists.

    Returns the effective chain position of the link (existing position on idempotent replay).
    """
    ts = ts if ts is not None else now_ms()
    position = next_chain_position(conn, batch_id, shard_key)
    conn.execute(
        """
        INSERT OR IGNORE INTO publish_chain_links (
            batch_id, shard_key, position, generation_id, content_fingerprint, link_role,
            decision, from_generation_id, pointer_version_before, pointer_version_after,
            manifest_checksum, created_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            batch_id,
            shard_key,
            position,
            generation_id,
            content_fingerprint,
            link_role,
            decision,
            from_generation_id,
            int(pointer_version_before),
            int(pointer_version_after),
            manifest_checksum,
            ts,
        ),
    )
    row = conn.execute(
        """
        SELECT position FROM publish_chain_links
        WHERE batch_id = ? AND shard_key = ? AND generation_id = ?
        """,
        (batch_id, shard_key, generation_id),
    ).fetchone()
    return int(row["position"]) if row is not None else position


def upsert_batch_shard(
    conn: sqlite3.Connection,
    decision: ConvergenceDecision,
    *,
    ts: int | None = None,
) -> None:
    """Persist the latest converged state of one batch/shard (one row per batch+shard)."""
    ts = ts if ts is not None else now_ms()
    conn.execute(
        """
        INSERT INTO publish_batch_shards (
            batch_id, shard_key, original_generation_id, converged_generation_id,
            content_fingerprint, decision, pointer_version_before, pointer_version_after,
            pointer_advanced, updated_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(batch_id, shard_key) DO UPDATE SET
            original_generation_id = excluded.original_generation_id,
            converged_generation_id = excluded.converged_generation_id,
            content_fingerprint = excluded.content_fingerprint,
            decision = excluded.decision,
            pointer_version_before = excluded.pointer_version_before,
            pointer_version_after = excluded.pointer_version_after,
            pointer_advanced = excluded.pointer_advanced,
            updated_at_ms = excluded.updated_at_ms
        """,
        (
            decision.batch_id,
            decision.shard_key,
            decision.original_generation_id,
            decision.generation_id,
            decision.content_fingerprint,
            decision.decision,
            int(decision.pointer_version_before),
            int(decision.pointer_version_after),
            1 if decision.pointer_advanced else 0,
            ts,
        ),
    )


def get_chain_links(conn: sqlite3.Connection, batch_id: str) -> list[dict[str, Any]]:
    rows = conn.execute(
        """
        SELECT * FROM publish_chain_links
        WHERE batch_id = ?
        ORDER BY shard_key ASC, position ASC, link_id ASC
        """,
        (batch_id,),
    ).fetchall()
    return [dict(r) for r in rows]


def get_batch_shards(conn: sqlite3.Connection, batch_id: str) -> list[dict[str, Any]]:
    rows = conn.execute(
        """
        SELECT * FROM publish_batch_shards
        WHERE batch_id = ?
        ORDER BY shard_key ASC
        """,
        (batch_id,),
    ).fetchall()
    return [dict(r) for r in rows]


def list_retry_attempts(conn: sqlite3.Connection, batch_id: str, limit: int = 50) -> list[dict[str, Any]]:
    rows = conn.execute(
        """
        SELECT * FROM publish_retry_attempts
        WHERE batch_id = ?
        ORDER BY attempt_id ASC
        LIMIT ?
        """,
        (batch_id, limit),
    ).fetchall()
    return [dict(r) for r in rows]
