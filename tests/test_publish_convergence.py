"""Dedicated tests for M8 publish retry convergence and the rollbackable generation chain.

These tests pin the four guarantees from the task brief:

* state-driven reuse-or-mint decision per shard (no blanket reuse, no blanket new generation);
* a retry never rewrites an already registered/effective generation's content (file bytes +
  registry checksum stay stable);
* an identical-content retry adds no generation and does not advance pointer versions
  (idempotent no-op);
* late delist tombstones folded into recovery stay hidden in national search through
  convergence and chain rollback.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import tempfile
import threading
import unittest
from pathlib import Path

from car_listing_shard.api import ShardApiContext, dispatch_call
from car_listing_shard.attr_shard_builder.service import AttrShardBuilderService
from car_listing_shard.cli import main as cli_main
from car_listing_shard.core.shard_ledger_db import (
    GenerationImmutabilityError,
    ShardLedgerDB,
    StalePointerVersionError,
    load_topology_config,
)
from car_listing_shard.generation_pointer.contracts import PointerCommitRequest
from car_listing_shard.generation_pointer.service import GenerationPointerService
from car_listing_shard.publish_convergence.contracts import (
    DECISION_ALREADY_CONVERGED,
    DECISION_CREATE_ORIGINAL,
    DECISION_MINT_RETRY,
    DECISION_REUSE_ORIGINAL,
    DECISION_REUSE_REGISTERED,
    PublishConvergenceRequest,
)
from car_listing_shard.publish_convergence.convergence_engine import (
    content_fingerprint_manifest,
)
from car_listing_shard.publish_convergence.scenario import (
    LATE_DELIST_VINS,
    ROOT_GENERATION_ID,
    run_retry_convergence_scenario,
)
from car_listing_shard.publish_convergence.service import PublishRetryCoordinatorService
from car_listing_shard.tombstone_sweeper.contracts import TombstoneMarkRequest
from car_listing_shard.tombstone_sweeper.service import TombstoneSweeperService
from car_listing_shard.vehicle_feed_parser.service import VehicleFeedParserService

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"
EVAL_TS = 1765000000000


class ConvergenceTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.data_dir = Path(self.tmp.name)
        self.ledger = ShardLedgerDB(self.data_dir)
        self.topology = load_topology_config()
        self.parser = VehicleFeedParserService(self.topology)
        self.builder = AttrShardBuilderService(self.ledger)
        self.pointers = GenerationPointerService(self.ledger)
        self.sweeper = TombstoneSweeperService(self.ledger)
        self.coordinator = PublishRetryCoordinatorService(
            self.ledger,
            self.topology,
            parser=self.parser,
            builder=self.builder,
            pointers=self.pointers,
            sweeper=self.sweeper,
        )
        self.gen1_records = self.parser.parse_feed_file(
            SAMPLE_DIR / "national_listings_gen1.jsonl", evaluation_ts_ms=EVAL_TS
        ).accepted_records
        gen2_report = self.parser.parse_feed_file(
            SAMPLE_DIR / "national_listings_gen2.jsonl", evaluation_ts_ms=EVAL_TS
        )
        self.gen2_records = gen2_report.accepted_records
        self.gen2_delist_vins = tuple(gen2_report.delist_vins)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def baseline_gen1(self, generation_id: str = "gen1_base"):
        built = self.builder.build_generation(
            generation_id, 1, self.gen1_records, carry_forward_active=False
        )
        commit = self.pointers.commit_build_result(built, actor="test_baseline")
        return built, commit

    def convergence_request(
        self,
        generation_id: str = "batch_g0",
        batch_id: str | None = "batch_test",
        records=None,
        **kwargs,
    ) -> PublishConvergenceRequest:
        return PublishConvergenceRequest(
            generation_id=generation_id,
            batch_id=batch_id,
            target_batch_seq=2,
            records=self.gen2_records if records is None else records,
            feed_delist_vins=self.gen2_delist_vins,
            actor="test_retry",
            reason="unit_retry",
            **kwargs,
        )

    def count_generation_rows(self, generation_id: str | None = None) -> int:
        conn = self.ledger.connect()
        try:
            if generation_id is None:
                return int(conn.execute("SELECT COUNT(*) AS c FROM shard_generations").fetchone()["c"])
            return int(
                conn.execute(
                    "SELECT COUNT(*) AS c FROM shard_generations WHERE generation_id = ?",
                    (generation_id,),
                ).fetchone()["c"]
            )
        finally:
            conn.close()

    def count_transitions(self) -> int:
        conn = self.ledger.connect()
        try:
            return int(conn.execute("SELECT COUNT(*) AS c FROM pointer_transitions").fetchone()["c"])
        finally:
            conn.close()


class TestRetryConvergenceScenario(unittest.TestCase):
    """The exact narrative scenario must converge with every invariant enforced."""

    def test_full_conflict_retry_convergence_chain_scenario(self) -> None:
        result = run_retry_convergence_scenario()
        self.assertEqual(result["status"], "ok", msg=json.dumps(result["invariants"], ensure_ascii=False))
        inv = result["invariants"]
        self.assertTrue(inv["conflict_observed"])
        self.assertTrue(inv["g0_never_rewritten"])
        self.assertTrue(inv["second_retry_idempotent"])
        self.assertTrue(inv["versions_unchanged_by_second_retry"])
        self.assertTrue(inv["chain_is_linear"])
        self.assertTrue(inv["late_delists_never_reappear"])
        self.assertTrue(inv["final_audit_clean"])

        first = result["convergence_first"]
        self.assertEqual(
            first["decision_counts"],
            {
                DECISION_ALREADY_CONVERGED: 1,
                DECISION_MINT_RETRY: 3,
                DECISION_REUSE_ORIGINAL: 2,
            },
        )
        self.assertEqual(first["new_generation_count"], 3)
        self.assertFalse(first["idempotent"])

        second = result["convergence_second"]
        self.assertTrue(second["idempotent"])
        self.assertEqual(second["decision_counts"], {DECISION_ALREADY_CONVERGED: 6})
        self.assertEqual(second["attempt_count"], 2)

        # Every late-delisted VIN stays out of national search at all recovery checkpoints.
        visibility = result["search_visibility"]
        for checkpoint in (
            "hidden_after_first_convergence",
            "hidden_after_batch_rollback",
            "hidden_after_post_rollback_sweep",
        ):
            self.assertEqual(sorted(visibility[checkpoint]), sorted(LATE_DELIST_VINS), checkpoint)

        # Batch rollback returns the three minted shards to the root G0.
        rb = result["batch_rollback"]
        self.assertEqual(rb["reverted_shard_count"], 3)
        self.assertEqual(set(rb["generations_after_rollback"].values()), {ROOT_GENERATION_ID})

        # Chain is one linear sequence per shard rooted at G0.
        chain = result["chain_summary"]
        self.assertEqual(set(chain.keys()), set(first["decisions"][i]["shard_key"] for i in range(6)))
        for shard, links in chain.items():
            self.assertEqual([link["position"] for link in links], list(range(1, len(links) + 1)))
            self.assertEqual(links[0]["generation_id"], ROOT_GENERATION_ID)


class TestIdempotentSameContentRetry(ConvergenceTestBase):
    def test_first_convergence_creates_root_generations_then_retry_is_noop(self) -> None:
        self.baseline_gen1()
        before_rows = self.count_generation_rows()
        before_transitions = self.count_transitions()

        r1 = self.coordinator.converge_publish(self.convergence_request())
        self.assertEqual(r1.status, "converged")
        self.assertEqual(r1.decision_counts().get(DECISION_CREATE_ORIGINAL), 6)
        self.assertEqual(r1.new_generation_count, 6)
        self.assertFalse(r1.idempotent)
        # Six shards advanced from baseline version 1 to G0 version 2.
        for d in r1.decisions:
            self.assertEqual(d.pointer_version_before, 1, d.shard_key)
            self.assertEqual(d.pointer_version_after, 2, d.shard_key)
            self.assertTrue(d.pointer_advanced)
        self.assertEqual(self.count_generation_rows(), before_rows + 6)
        self.assertEqual(self.count_transitions(), before_transitions + 6)

        # Identical retry: no new generations, no pointer version advances, no transitions.
        r2 = self.coordinator.converge_publish(self.convergence_request())
        self.assertTrue(r2.idempotent)
        self.assertEqual(r2.decision_counts(), {DECISION_ALREADY_CONVERGED: 6})
        self.assertEqual(r2.attempt_count, 2)
        for d in r2.decisions:
            self.assertFalse(d.pointer_advanced)
            self.assertEqual(d.pointer_version_before, d.pointer_version_after, 2)
        self.assertEqual(self.count_generation_rows(), before_rows + 6)
        self.assertEqual(self.count_transitions(), before_transitions + 6)

        chain = self.coordinator.get_generation_chain("batch_test")
        self.assertEqual(chain["attempt_count"], 2)
        for shard, links in chain["shards"].items():
            self.assertEqual(len(links), 1)
            self.assertEqual(links[0]["generation_id"], "batch_g0")

    def test_retry_with_unlinked_fresh_generation_id_still_reuses_content_match(self) -> None:
        self.baseline_gen1()
        # Attempt-1 artifacts exist under the original G0 but no pointer switch happened.
        self.builder.build_generation(
            "batch_g0", 2, self.gen2_records, delist_vins=self.gen2_delist_vins,
            carry_forward_active=True,
        )
        rows_before = self.count_generation_rows()

        # The retry caller passes a brand-new generation id and an unrelated batch id.
        request = self.convergence_request(
            generation_id="totally_new_gid", batch_id="unlinked_batch"
        )
        result = self.coordinator.converge_publish(request)
        self.assertEqual(result.status, "converged")
        # The engine detects the content-identical registered G0 and reuses it instead of
        # minting the caller's fresh id into a competing rollback version.
        self.assertEqual(
            result.decision_counts().get(DECISION_REUSE_REGISTERED), 6
        )
        for decision in result.decisions:
            self.assertEqual(decision.generation_id, "batch_g0")
            self.assertTrue(decision.pointer_advanced)
        self.assertEqual(self.count_generation_rows("totally_new_gid"), 0)
        self.assertEqual(self.count_generation_rows(), rows_before)
        for shard_key in [d.shard_key for d in result.decisions]:
            ptr = self.pointers.get_pointer(shard_key)
            self.assertEqual(ptr.generation_id, "batch_g0")
            self.assertEqual(ptr.pointer_version, 2)

        chain = self.coordinator.get_generation_chain("unlinked_batch")
        for links in chain["shards"].values():
            self.assertEqual([link["generation_id"] for link in links], ["batch_g0"])

    def test_content_fingerprint_is_generation_id_neutral(self) -> None:
        records = self.gen2_records[:1]
        m_a = self.builder.assemble_manifest(
            shard_key="north__midrange",
            generation_id="gen_a",
            target_batch_seq=2,
            region_bucket="north",
            price_band="midrange",
            documents={},
        )
        m_b = self.builder.assemble_manifest(
            shard_key="north__midrange",
            generation_id="gen_b",
            target_batch_seq=2,
            region_bucket="north",
            price_band="midrange",
            documents={},
        )
        self.assertEqual(content_fingerprint_manifest(m_a), content_fingerprint_manifest(m_b))
        m_c = self.builder.assemble_manifest(
            shard_key="north__midrange",
            generation_id="gen_a",
            target_batch_seq=2,
            region_bucket="north",
            price_band="midrange",
            documents={"VIN1": self._doc_from_record(records[0])},
        )
        self.assertNotEqual(
            content_fingerprint_manifest(m_a), content_fingerprint_manifest(m_c)
        )

    def _doc_from_record(self, record):
        from car_listing_shard.attr_shard_builder.shard_idf_indexer import record_to_shard_doc

        return record_to_shard_doc(record)


class TestPartialSuccessReuseAndImmutability(ConvergenceTestBase):
    def test_retry_reuses_original_g0_for_committed_and_pending_shards_without_rewrite(self) -> None:
        self.baseline_gen1()
        g0 = self.builder.build_generation(
            "batch_g0", 2, self.gen2_records, delist_vins=self.gen2_delist_vins,
            carry_forward_active=True,
        )
        target = "north__midrange"
        g0_path = Path(g0.manifest_paths[target])
        bytes_before = hashlib.sha256(g0_path.read_bytes()).hexdigest()
        checksum_before = g0.built_shards[target].manifest_checksum

        # Simulate the earlier partial attempt: north__midrange already switched to G0.
        versions = self.pointers.snapshot_expected_versions([target])
        self.pointers.commit_pointers(
            [
                PointerCommitRequest(
                    shard_key=target,
                    generation_id="batch_g0",
                    expected_version=versions[target],
                    manifest_checksum=checksum_before,
                    actor="partial_worker",
                )
            ]
        )

        result = self.coordinator.converge_publish(self.convergence_request())
        decisions = {d.shard_key: d for d in result.decisions}

        # Already-successful shard: identical content -> no advance, reuse live G0.
        done = decisions[target]
        self.assertEqual(done.decision, DECISION_ALREADY_CONVERGED)
        self.assertEqual(done.generation_id, "batch_g0")
        self.assertFalse(done.pointer_advanced)
        self.assertEqual(done.pointer_version_before, done.pointer_version_after)

        # Pending shards reuse the registered immutable G0 and join with fresh versions.
        pending = decisions["east__premium"]
        self.assertEqual(pending.decision, DECISION_REUSE_ORIGINAL)
        self.assertEqual(pending.generation_id, "batch_g0")
        self.assertTrue(pending.pointer_advanced)

        # G0 on the already-effective shard was never rewritten.
        bytes_after = hashlib.sha256(g0_path.read_bytes()).hexdigest()
        self.assertEqual(bytes_before, bytes_after)
        row, manifest = self.builder.get_registered_generation(target, "batch_g0")
        self.assertEqual(row["manifest_checksum"], checksum_before)
        self.assertEqual(manifest.manifest_checksum, checksum_before)

        # A second retry is fully idempotent across all shards.
        second = self.coordinator.converge_publish(self.convergence_request())
        self.assertTrue(second.idempotent)
        self.assertEqual(
            set(second.decision_counts()), {DECISION_ALREADY_CONVERGED}
        )

    def test_builder_refuses_to_rewrite_registered_generation_with_different_content(self) -> None:
        import dataclasses

        self.baseline_gen1()
        rec = self.gen1_records[0]  # HLX14B2F7N1100014 -> west__premium
        self.builder.build_generation("same_gid", 1, [rec], carry_forward_active=False)
        mutated = dataclasses.replace(rec, price_wan=rec.price_wan + 1.0, revision_seq=rec.revision_seq + 1)
        with self.assertRaises(GenerationImmutabilityError):
            # Same generation id/shard but different document content -> must not overwrite.
            self.builder.build_generation("same_gid", 1, [mutated], carry_forward_active=False)
        # Identical rebuild is tolerated (same canonical checksum, artifact preserved).
        rebuilt = self.builder.build_generation("same_gid", 1, [rec], carry_forward_active=False)
        self.assertEqual(list(rebuilt.built_shards), ["west__premium"])
        row, manifest = self.builder.get_registered_generation("west__premium", "same_gid")
        self.assertEqual(len(manifest.documents), 1)
        self.assertAlmostEqual(list(manifest.documents.values())[0].price_wan, rec.price_wan)
        self.assertEqual(row["doc_count"], 1)


class TestLateDelistConvergence(ConvergenceTestBase):
    def test_late_tombstone_mints_successor_and_keeps_vin_out_of_national_search(self) -> None:
        self.baseline_gen1()
        # Attempt-1 G0 built for the gen2 batch with carry-forward (contains the sold VIN).
        self.builder.build_generation(
            "batch_g0", 2, self.gen2_records, delist_vins=self.gen2_delist_vins,
            carry_forward_active=True,
        )
        # Late delist arrives after G0 artifacts exist but before the retry converges.
        sold_vin = "LBV5S3108M5100002"  # north__premium, present in gen1 carried into G0
        self.sweeper.mark_tombstones(
            [TombstoneMarkRequest(vin=sold_vin, reason="late_sold", sold_at_ms=EVAL_TS + 200000)]
        )

        result = self.coordinator.converge_publish(self.convergence_request())
        decisions = {d.shard_key: d for d in result.decisions}
        north_premium = decisions["north__premium"]
        self.assertEqual(north_premium.decision, DECISION_MINT_RETRY)
        self.assertNotEqual(north_premium.generation_id, "batch_g0")
        self.assertTrue(north_premium.generation_id.startswith("batch_g0__r"))
        self.assertTrue(north_premium.pointer_advanced)
        self.assertIn(sold_vin, north_premium.tombstoned_vins)

        # Root G0 remains registered and immutable; the successor is a separate chain link.
        root_row, root_manifest = self.builder.get_registered_generation(
            "north__premium", "batch_g0"
        )
        self.assertIsNotNone(root_row)
        self.assertIn(sold_vin, root_manifest.documents)  # root content preserved
        succ_row, succ_manifest = self.builder.get_registered_generation(
            "north__premium", north_premium.generation_id
        )
        self.assertIsNotNone(succ_row)
        self.assertNotIn(sold_vin, succ_manifest.documents)  # recovery snapshot is clean

        # National search must not surface the late-delisted VIN.
        visibility = self.coordinator.national_search_hidden_vins(vins=[sold_vin])
        self.assertEqual(visibility["hidden_vins"], [sold_vin])
        self.assertEqual(visibility["visible_vins"], [])

        # Repeat retry converges onto the minted successor with no new generation/version.
        second = self.coordinator.converge_publish(self.convergence_request())
        self.assertTrue(second.idempotent)
        again = {d.shard_key: d for d in second.decisions}["north__premium"]
        self.assertEqual(again.decision, DECISION_ALREADY_CONVERGED)
        self.assertEqual(again.generation_id, north_premium.generation_id)
        self.assertEqual(again.pointer_version_after, north_premium.pointer_version_after)

        chain = self.coordinator.get_generation_chain("batch_test")
        north_chain = chain["shards"]["north__premium"]
        self.assertEqual([link["generation_id"] for link in north_chain],
                         ["batch_g0", north_premium.generation_id])
        self.assertEqual([link["position"] for link in north_chain], [1, 2])

    def test_late_delist_on_already_live_g0_does_not_rewrite_it(self) -> None:
        self.baseline_gen1()
        g0 = self.builder.build_generation(
            "batch_g0", 2, self.gen2_records, carry_forward_active=True
        )
        target = "east__midrange"
        tesla_vin = "LRW3E7FA7NC100005"  # carried gen1 doc inside live G0 east__midrange
        g0_path = Path(g0.manifest_paths[target])

        # The earlier attempt already switched this shard to G0 and it is externally effective.
        self.pointers.commit_pointers(
            [
                PointerCommitRequest(
                    shard_key=target,
                    generation_id="batch_g0",
                    expected_version=self.pointers.snapshot_expected_versions([target])[target],
                    manifest_checksum=g0.built_shards[target].manifest_checksum,
                )
            ]
        )
        before = hashlib.sha256(g0_path.read_bytes()).hexdigest()

        # Late delist record arrives after G0 is live.
        self.sweeper.mark_tombstones(
            [TombstoneMarkRequest(vin=tesla_vin, reason="late_deposit", sold_at_ms=EVAL_TS + 300000,
                                  shard_key=target)]
        )
        result = self.coordinator.converge_publish(self.convergence_request())
        decision = {d.shard_key: d for d in result.decisions}[target]
        self.assertEqual(decision.decision, DECISION_MINT_RETRY)
        self.assertNotEqual(decision.generation_id, "batch_g0")
        # The live-but-now-stale-content G0 file is untouched.
        self.assertEqual(hashlib.sha256(g0_path.read_bytes()).hexdigest(), before)
        visibility = self.coordinator.national_search_hidden_vins(vins=[tesla_vin])
        self.assertEqual(visibility["hidden_vins"], [tesla_vin])


class TestConflictRedrive(ConvergenceTestBase):
    def test_stale_caller_expected_versions_do_not_block_state_driven_retry(self) -> None:
        self.baseline_gen1()
        self.builder.build_generation(
            "batch_g0", 2, self.gen2_records, delist_vins=self.gen2_delist_vins,
            carry_forward_active=True,
        )
        # The retrying worker still holds a pre-conflict snapshot (expected 0 on every shard).
        request = self.convergence_request(
            expected_versions={shard: 0 for shard in
                               ["east__midrange", "east__premium", "north__midrange",
                                "north__premium", "south__midrange", "west__premium"]}
        )
        result = self.coordinator.converge_publish(request)
        self.assertEqual(result.status, "converged")
        self.assertEqual(result.rounds, 1)  # coordinator drives from actual state, no conflict loop
        self.assertFalse(result.idempotent)
        for decision in result.decisions:
            ptr = self.pointers.get_pointer(decision.shard_key)
            self.assertEqual(ptr.generation_id, "batch_g0")

    def test_conflicting_commit_is_redriven_against_actual_state_and_converges(self) -> None:
        self.baseline_gen1()
        real_commit = self.pointers.commit_pointers
        calls = {"n": 0}

        def flaky_commit(requests):
            calls["n"] += 1
            if calls["n"] == 1:
                raise StalePointerVersionError(
                    shard_key=requests[0].shard_key, expected_version=999, actual_version=1
                )
            return real_commit(requests)

        self.pointers.commit_pointers = flaky_commit  # type: ignore[method-assign]
        result = self.coordinator.converge_publish(self.convergence_request())
        self.assertEqual(result.status, "converged")
        self.assertEqual(result.rounds, 2)
        self.assertEqual(result.conflict_rounds, 1)
        self.assertEqual(calls["n"], 2)
        self.assertFalse(result.idempotent)
        # Chain ledger recorded the conflict round as an attempt diagnostic.
        chain = self.coordinator.get_generation_chain("batch_test")
        outcomes = [a["outcome"] for a in chain["retry_attempts"]]
        self.assertIn("conflict", outcomes)
        self.assertIn("converged", outcomes)


class TestConcurrentConvergence(ConvergenceTestBase):
    def test_parallel_retries_of_same_batch_converge_to_one_chain(self) -> None:
        self.baseline_gen1()
        errors: list[BaseException] = []
        results: list = []
        barrier = threading.Barrier(4)

        def worker() -> None:
            try:
                barrier.wait(timeout=10)
                req = self.convergence_request(batch_id="concurrent_batch")
                results.append(self.coordinator.converge_publish(req))
            except BaseException as exc:  # noqa: BLE001 - collect any thread failure
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)

        self.assertEqual(errors, [], msg=[repr(e) for e in errors])
        self.assertEqual(len(results), 4)
        for result in results:
            self.assertEqual(result.status, "converged")

        # Every batch shard ends at the single root G0 at exactly version 2
        # (baseline v1 + one atomic G0 switch); racing retries only re-drive to no-op.
        batch_shards = [d.shard_key for d in results[0].decisions]
        self.assertEqual(len(batch_shards), 6)
        for shard_key in batch_shards:
            ptr = self.pointers.get_pointer(shard_key)
            self.assertIsNotNone(ptr)
            self.assertEqual(ptr.generation_id, "batch_g0", shard_key)
            self.assertEqual(ptr.pointer_version, 2, shard_key)

        chain = self.coordinator.get_generation_chain("concurrent_batch")
        for shard, links in chain["shards"].items():
            gen_ids = [link["generation_id"] for link in links]
            self.assertEqual(gen_ids, ["batch_g0"], shard)
            self.assertEqual([link["position"] for link in links], [1])

        # Full cross-module audit stays clean (checksums + monotonic lineage + zero zombies).
        from car_listing_shard.shard_audit_trail.service import ShardAuditTrailService

        audit = ShardAuditTrailService(self.ledger).run_audit(persist=False)
        self.assertTrue(audit.passed, msg=[f.message for f in audit.findings])
        self.assertEqual(audit.mismatch_count, 0)
        self.assertEqual(audit.total_physical_zombies, 0)


class TestConvergenceApiAndCli(unittest.TestCase):
    def test_http_publish_retry_endpoint_converges_idempotently(self) -> None:
        sample_dir = SAMPLE_DIR
        g2_rows = [
            json.loads(line)
            for line in (sample_dir / "national_listings_gen2.jsonl").read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        with tempfile.TemporaryDirectory() as tmpdir:
            ctx = ShardApiContext(Path(tmpdir))
            code, routes = dispatch_call("GET", "/routes", None, None, ctx)
            self.assertEqual(code, 200)
            self.assertIn("/api/publish/retry", [r["path"] for r in routes["routes"]])

            body = {
                "generation_id": "api_rc_g0",
                "batch_id": "api_batch_1",
                "batch_seq": 2,
                "evaluation_ts_ms": EVAL_TS,
                "records": g2_rows,
            }
            code, first = dispatch_call("POST", "/api/publish/retry", body, None, ctx)
            self.assertEqual(code, 200, msg=json.dumps(first, ensure_ascii=False)[:800])
            self.assertEqual(first["status"], "converged")
            self.assertEqual(first["decision_counts"].get(DECISION_CREATE_ORIGINAL), 6)
            self.assertFalse(first["idempotent"])

            code, second = dispatch_call("POST", "/api/publish/retry", body, None, ctx)
            self.assertEqual(code, 200)
            self.assertTrue(second["idempotent"])
            self.assertEqual(second["decision_counts"], {DECISION_ALREADY_CONVERGED: 6})

            code, chain_resp = dispatch_call(
                "GET", "/api/publish/chain", None, {"batch_id": ["api_batch_1"]}, ctx
            )
            self.assertEqual(code, 200)
            self.assertEqual(chain_resp["batch_id"], "api_batch_1")
            self.assertEqual(chain_resp["original_generation_id"], "api_rc_g0")
            self.assertEqual(chain_resp["shard_count"], 6)
            self.assertEqual(chain_resp["status"], "converged")

            code_404, not_found = dispatch_call(
                "GET", "/api/publish/chain", None, {"batch_id": ["missing"]}, ctx
            )
            self.assertEqual(code_404, 404)
            self.assertEqual(not_found["error"], "unknown_publish_batch")

            # Convergence mode is also reachable through /api/publish with a batch id.
            code, via_publish = dispatch_call(
                "POST",
                "/api/publish",
                {**body, "generation_id": "api_rc_g0_other", "batch_id": "api_batch_1"},
                None,
                ctx,
            )
            self.assertEqual(code, 200)
            self.assertEqual(via_publish["mode"], "converged_retry")
            self.assertTrue(via_publish["convergence"]["idempotent"])

    def test_cli_publish_retry_is_idempotent_and_retry_demo_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            data_dir = Path(tmpdir)
            common = [
                "--data-dir", str(data_dir), "publish-retry",
                "--feed", str(SAMPLE_DIR / "national_listings_gen1.jsonl"),
                "--generation-id", "cli_rc_g0",
                "--batch-seq", "1",
                "--eval-ts-ms", str(EVAL_TS),
            ]
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                rc = cli_main(common)
            self.assertEqual(rc, 0)
            first = json.loads(stdout.getvalue())
            self.assertFalse(first["idempotent"])
            self.assertEqual(first["decision_counts"].get(DECISION_CREATE_ORIGINAL), 13)

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                rc = cli_main(common)
            self.assertEqual(rc, 0)
            second = json.loads(stdout.getvalue())
            self.assertTrue(second["idempotent"])
            self.assertEqual(second["decision_counts"], {DECISION_ALREADY_CONVERGED: 13})

        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            rc = cli_main(["retry-demo"])
        self.assertEqual(rc, 0)
        demo = json.loads(stdout.getvalue())
        self.assertEqual(demo["status"], "ok", msg=json.dumps(demo["invariants"], ensure_ascii=False))


class TestCompatibilityImports(unittest.TestCase):
    def test_retry_oriented_alias_package_exposes_same_service(self) -> None:
        from car_listing_shard.publish_retry import (
            PublishRetryCoordinatorService as AliasService,
        )
        from car_listing_shard.publish_convergence import (
            PublishRetryCoordinatorService as CanonicalService,
        )
        self.assertIs(AliasService, CanonicalService)
        from car_listing_shard.publish_retry.service import PublishRetryCoordinatorService as S2
        self.assertIs(S2, CanonicalService)


if __name__ == "__main__":
    unittest.main()
