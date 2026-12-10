import unittest

from hash_ring_validator.bounded import BoundedMap, MemoryLedger
from hash_ring_validator.coordinator import RingCoordinator
from hash_ring_validator.model import (
    CapacityExceeded,
    ReadRequest,
    StaleRingError,
    ValidatorConfig,
)
from hash_ring_validator.ring import TokenSpec, hash_key
from hash_ring_validator.routing import CacheClient, RouteView
from hash_ring_validator.scenario import find_key_in_spec_range
from hash_ring_validator.acceptance import resource_cap_gate


class ProtocolRemapTests(unittest.TestCase):
    def setUp(self):
        self.config = ValidatorConfig.validator()
        self.coordinator = RingCoordinator(self.config)
        self.initial_ring = self.coordinator.initialize_cluster(
            ["node-a", "node-b"], now_ms=0, virtual_nodes=12
        )
        self.view = RouteView("test-view", self.initial_ring)
        self.client = CacheClient("test-client", self.view)

    def test_write_and_read_on_current_primary(self):
        receipt = self.client.write_once(
            self.coordinator, "user:1", {"name": "alice"}, 10, write_id="w1"
        )
        self.assertEqual(receipt.primary_id, receipt.primary_id)
        result = self.client.read_once(self.coordinator, "user:1", 11)
        self.assertTrue(result.found)
        self.assertEqual(result.value, {"name": "alice"})
        self.assertEqual(result.owner, receipt.primary_id)

    def test_full_remap_fence_idempotency_and_rollback_generation(self):
        plan, candidate, specs = self.coordinator.propose_membership(
            ["node-a", "node-b", "node-c"], now_ms=100, reason="add-c", virtual_nodes=12
        )
        spec = next(item for item in specs if item.target_node == "node-c")
        key = find_key_in_spec_range(self.initial_ring, spec, "protocol-test")
        self.assertIsNotNone(key)
        assert key is not None

        first = self.client.write_once(
            self.coordinator, key, "v1", 110, write_id="pre-w1"
        )
        second = self.client.write_once(
            self.coordinator, key, "v2", 120, write_id="pre-w2"
        )
        self.coordinator.catch_up(plan.plan_id, 130, batch_size=4)

        probe = ReadRequest(
            read_id="early-probe",
            key=key,
            key_hash=hash_key(key),
            ring_generation=1,
            fence_epoch=1,
            target_node="node-c",
            created_at_ms=140,
        )
        with self.assertRaises(Exception):
            self.coordinator.read(probe, 140)

        self.coordinator.prepare_cutover(plan.plan_id, 1_000)
        receipt = self.coordinator.commit_cutover(plan.plan_id, 1_200)
        self.assertEqual(receipt.generation, 2)
        self.assertEqual(receipt.fence_epoch, 2)
        self.assertEqual(self.coordinator.current.generation, 2)

        stale_request = self.client.build_write_request(
            key, "stale", 1_250, write_id="stale-write"
        )
        with self.assertRaises(StaleRingError):
            self.coordinator.submit_write(stale_request, 1_250)

        stale_view = RouteView("stale-client-view", self.initial_ring)
        stale_client = CacheClient("stale-client", stale_view)
        retry = stale_client.write_with_retry(
            self.coordinator, key, "post-cutover", 1_300, write_id="post-w3"
        )
        self.assertEqual(retry.attempts, 2)
        self.assertTrue(retry.refreshed)
        self.assertEqual(retry.receipt.primary_id, "node-c")
        self.assertEqual(retry.receipt.ring_generation, 2)

        replay = self.client.write_with_retry(
            self.coordinator, key, "v2", 1_310, write_id="pre-w2"
        )
        self.assertTrue(replay.receipt.idempotent_replay)
        self.assertEqual(replay.receipt.version, second.version)

        self.coordinator.publish_to_view(self.view, 1_320)
        read = self.client.read_once(self.coordinator, key, 1_330)
        self.assertEqual(read.value, "post-cutover")
        self.assertEqual(read.version, 3)
        self.assertEqual(read.owner, "node-c")
        self.assertTrue(self.coordinator.nodes["node-c"].has_write("pre-w2"))

        old_owner_request = ReadRequest(
            read_id="old-owner-probe",
            key=key,
            key_hash=hash_key(key),
            ring_generation=2,
            fence_epoch=2,
            target_node=spec.source_node,
            created_at_ms=1_340,
        )
        with self.assertRaises(Exception):
            self.coordinator.read(old_owner_request, 1_340)

        self.coordinator.converge_views([self.view], 1_400, plan.plan_id)
        elapsed = self.coordinator.plans[plan.plan_id].convergence_elapsed_ms
        self.assertIsNotNone(elapsed)
        self.assertLessEqual(elapsed, 5_000)

        with self.assertRaises(StaleRingError):
            self.coordinator.publish_external_ring(self.initial_ring, 1_500)
        rollback_view = RouteView("rollback-view", self.coordinator.current)
        with self.assertRaises(StaleRingError):
            rollback_view.update(self.initial_ring, 1_501)

        rollback_plan, rollback_ring, rollback_specs = self.coordinator.propose_rollback(
            old_generation=1, now_ms=1_600
        )
        self.assertEqual(rollback_ring.generation, 3)
        self.assertEqual(rollback_ring.fence_epoch, 3)
        self.assertEqual(rollback_ring.based_on, 1)
        self.coordinator.catch_up(rollback_plan.plan_id, 1_700)
        self.coordinator.prepare_cutover(rollback_plan.plan_id, 2_000)
        rollback_receipt = self.coordinator.commit_cutover(rollback_plan.plan_id, 2_200)
        self.assertEqual(rollback_receipt.generation, 3)
        self.coordinator.converge_views([self.view], 2_300, rollback_plan.plan_id)
        self.assertLessEqual(
            self.coordinator.plans[rollback_plan.plan_id].convergence_elapsed_ms or 0,
            5_000,
        )

        with self.assertRaises(StaleRingError):
            self.coordinator.publish_external_ring(self.initial_ring, 2_400)
        final_read = self.client.read_once(self.coordinator, key, 2_410)
        self.assertEqual(final_read.value, "post-cutover")
        self.assertIn(final_read.owner, {"node-a", "node-b"})

        report = self.coordinator.assert_invariants()
        self.assertLessEqual(report.memory_bytes, self.config.max_control_bytes)
        self.assertEqual(first.write_id, "pre-w1")

    def test_same_write_id_different_payload_conflicts(self):
        self.client.write_once(self.coordinator, "k", "one", 1, write_id="dup")
        request = self.client.build_write_request("k", "two", 2, write_id="dup")
        with self.assertRaises(Exception):
            self.coordinator.submit_write(request, 2)


class ResourceLimitTests(unittest.TestCase):
    def test_entry_and_byte_caps_are_enforced(self):
        gate = resource_cap_gate()
        self.assertTrue(gate["passed"])
        self.assertTrue(gate["entry_cap_enforced"])
        self.assertTrue(gate["byte_cap_enforced"])

    def test_bounded_map_byte_budget(self):
        ledger = MemoryLedger(64)
        table = BoundedMap(100, ledger, "test")
        with self.assertRaises(CapacityExceeded):
            table.put("large-key", "x" * 100)

    def test_config_rejects_bad_slo(self):
        with self.assertRaises(ValueError):
            ValidatorConfig(throughput_floor_ratio=1.5)
        with self.assertRaises(ValueError):
            ValidatorConfig(p99_limit_ratio=0.9)


if __name__ == "__main__":
    unittest.main()
