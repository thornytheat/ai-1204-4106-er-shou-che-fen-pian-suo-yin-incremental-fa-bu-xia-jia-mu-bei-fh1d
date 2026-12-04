"""Service facade for building and persisting attribute shard generations."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Iterable

from car_listing_shard.attr_shard_builder.contracts import (
    ShardBuildResult,
    ShardDocument,
    ShardGenerationManifest,
)
from car_listing_shard.attr_shard_builder.shard_idf_indexer import (
    assemble_shard_manifest,
    partition_records_without_future_leakage,
)
from car_listing_shard.core.shard_ledger_db import (
    GenerationImmutabilityError,
    ShardLedgerDB,
    read_json_file,
    write_json_atomic,
)
from car_listing_shard.vehicle_feed_parser.contracts import ListingRecord


class AttrShardBuilderService:
    """Builds regional x price-band shard snapshots and writes atomic manifests + SQLite metadata."""

    def __init__(self, ledger_db: ShardLedgerDB) -> None:
        self.ledger_db = ledger_db

    def load_manifest(self, manifest_path: Path | str) -> ShardGenerationManifest:
        """Load a persisted shard generation manifest from disk."""
        raw = read_json_file(Path(manifest_path))
        return ShardGenerationManifest.from_dict(raw)

    def assemble_manifest(
        self,
        *,
        shard_key: str,
        generation_id: str,
        target_batch_seq: int,
        region_bucket: str,
        price_band: str,
        documents: dict[str, ShardDocument],
        tombstoned_vins: Iterable[str] = (),
    ) -> ShardGenerationManifest:
        """Public boundary to assemble a checksummed immutable shard snapshot without persisting."""
        return assemble_shard_manifest(
            shard_key=shard_key,
            generation_id=generation_id,
            batch_seq=target_batch_seq,
            region_bucket=region_bucket,
            price_band=price_band,
            documents=documents,
            tombstoned_vins=tombstoned_vins,
        )

    def get_registered_generation(
        self, shard_key: str, generation_id: str
    ) -> tuple[dict[str, Any] | None, ShardGenerationManifest | None]:
        """Return the registered registry row (as dict) and its loaded manifest for a generation."""
        conn = self.ledger_db.connect()
        try:
            row = conn.execute(
                """
                SELECT shard_key, generation_id, batch_seq, region_bucket, price_band,
                       doc_count, tombstone_count, manifest_path, manifest_checksum, created_at_ms
                FROM shard_generations
                WHERE shard_key = ? AND generation_id = ?
                """,
                (shard_key, generation_id),
            ).fetchone()
            if row is None:
                return None, None
            row_dict = dict(row)
            manifest = None
            manifest_path = Path(str(row["manifest_path"]))
            if manifest_path.is_file():
                manifest = self.load_manifest(manifest_path)
            return row_dict, manifest
        finally:
            conn.close()

    def persist_generation_artifact(
        self,
        manifest: ShardGenerationManifest,
        now_ms: int | None = None,
    ) -> Path:
        """Atomically persist a generation manifest and register it under immutable semantics.

        A generation identity ``(shard_key, generation_id)`` is write-once: if a registry row
        already exists with a different canonical checksum the call raises
        ``GenerationImmutabilityError`` instead of overwriting content that may already be live.
        Identical content is a no-op (the existing artifact and row are preserved).
        """
        ts = now_ms if now_ms is not None else int(time.time() * 1000)
        manifest_path = self.ledger_db.manifest_path_for(manifest.shard_key, manifest.generation_id)
        conn = self.ledger_db.connect()
        try:
            existing = conn.execute(
                "SELECT manifest_checksum FROM shard_generations "
                "WHERE shard_key = ? AND generation_id = ?",
                (manifest.shard_key, manifest.generation_id),
            ).fetchone()
            if existing is not None and str(existing["manifest_checksum"]) != manifest.manifest_checksum:
                raise GenerationImmutabilityError(
                    manifest.shard_key,
                    manifest.generation_id,
                    f"registered_checksum={existing['manifest_checksum']} "
                    f"new_checksum={manifest.manifest_checksum}",
                )
            if existing is None or not manifest_path.is_file():
                write_json_atomic(manifest_path, manifest.to_dict())
            conn.execute(
                """
                INSERT INTO shard_generations (
                    shard_key, generation_id, batch_seq, region_bucket, price_band,
                    doc_count, tombstone_count, manifest_path, manifest_checksum, created_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(shard_key, generation_id) DO NOTHING
                """,
                (
                    manifest.shard_key,
                    manifest.generation_id,
                    manifest.batch_seq,
                    manifest.region_bucket,
                    manifest.price_band,
                    len(manifest.documents),
                    len(manifest.tombstoned_vins),
                    str(manifest_path),
                    manifest.manifest_checksum,
                    ts,
                ),
            )
            conn.commit()
            return manifest_path
        finally:
            conn.close()

    def load_manifest(self, manifest_path: Path | str) -> ShardGenerationManifest:
        """Load a persisted shard generation manifest from disk."""
        raw = read_json_file(Path(manifest_path))
        return ShardGenerationManifest.from_dict(raw)

    def _load_active_manifest_for_shard(self, shard_key: str) -> ShardGenerationManifest | None:
        conn = self.ledger_db.connect()
        try:
            row = conn.execute(
                """
                SELECT g.manifest_path
                FROM active_pointers p
                JOIN shard_generations g
                  ON g.shard_key = p.shard_key AND g.generation_id = p.generation_id
                WHERE p.shard_key = ?
                """,
                (shard_key,),
            ).fetchone()
            if row is None:
                return None
            return self.load_manifest(row["manifest_path"])
        finally:
            conn.close()

    def build_generation(
        self,
        generation_id: str,
        target_batch_seq: int,
        records: Iterable[ListingRecord],
        delist_vins: Iterable[str] = (),
        carry_forward_active: bool = True,
    ) -> ShardBuildResult:
        """Build shard manifests for all impacted shards at `target_batch_seq` without future leakage."""
        grouped, future_skipped = partition_records_without_future_leakage(records, target_batch_seq)
        delist_set = {v.strip().upper() for v in delist_vins if v.strip()}
        result = ShardBuildResult(
            generation_id=generation_id,
            target_batch_seq=target_batch_seq,
            future_batch_skipped_vins=future_skipped,
        )

        now_ms = int(time.time() * 1000)
        with self.ledger_db.transaction(immediate=True) as conn:
            for shard_key in sorted(grouped):
                incoming_docs = grouped[shard_key]
                region_bucket, price_band = shard_key.split("__", 1)
                merged_docs: dict[str, ShardDocument] = {}

                if carry_forward_active:
                    prior = self._load_active_manifest_for_shard(shard_key)
                    if prior is not None:
                        for vin, old_doc in prior.documents.items():
                            if vin not in delist_set and old_doc.batch_seq <= target_batch_seq:
                                merged_docs[vin] = old_doc

                for doc in incoming_docs:
                    if doc.vin not in delist_set:
                        merged_docs[doc.vin] = doc

                manifest = assemble_shard_manifest(
                    shard_key=shard_key,
                    generation_id=generation_id,
                    batch_seq=target_batch_seq,
                    region_bucket=region_bucket,
                    price_band=price_band,
                    documents=merged_docs,
                    tombstoned_vins=(),
                )
                manifest_path = self.ledger_db.manifest_path_for(shard_key, generation_id)

                # Write-once guard: never rewrite a registered generation with different content.
                existing_row = conn.execute(
                    "SELECT manifest_checksum FROM shard_generations "
                    "WHERE shard_key = ? AND generation_id = ?",
                    (shard_key, generation_id),
                ).fetchone()
                if existing_row is not None and str(existing_row["manifest_checksum"]) != manifest.manifest_checksum:
                    raise GenerationImmutabilityError(
                        shard_key,
                        generation_id,
                        f"registered_checksum={existing_row['manifest_checksum']} "
                        f"rebuilt_checksum={manifest.manifest_checksum}",
                    )
                if existing_row is None or not manifest_path.is_file():
                    write_json_atomic(manifest_path, manifest.to_dict())

                conn.execute(
                    """
                    INSERT INTO shard_generations (
                        shard_key, generation_id, batch_seq, region_bucket, price_band,
                        doc_count, tombstone_count, manifest_path, manifest_checksum, created_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(shard_key, generation_id) DO NOTHING
                    """,
                    (
                        shard_key,
                        generation_id,
                        target_batch_seq,
                        region_bucket,
                        price_band,
                        len(manifest.documents),
                        len(manifest.tombstoned_vins),
                        str(manifest_path),
                        manifest.manifest_checksum,
                        now_ms,
                    ),
                )
                result.built_shards[shard_key] = manifest
                result.manifest_paths[shard_key] = str(manifest_path)
                result.total_indexed_docs += len(manifest.documents)

        return result
