import unittest

from hash_ring_validator.model import RING_SPACE, RingStatus, TokenSpec
from hash_ring_validator.ring import RingSnapshot, hash_key, overlay_transfers


class HashRingTests(unittest.TestCase):
    def test_hash_is_deterministic_and_in_space(self):
        first = hash_key("cache-key")
        second = hash_key("cache-key")
        self.assertEqual(first, second)
        self.assertIsInstance(first, int)
        self.assertGreaterEqual(first, 0)
        self.assertLess(first, RING_SPACE)
        self.assertNotEqual(hash_key("cache-key-1"), hash_key("cache-key-2"))

    def test_arcs_partition_full_space_without_overlap(self):
        ring = RingSnapshot.from_members(
            generation=1,
            fence_epoch=1,
            created_at_ms=0,
            reason="test",
            members=["a", "b", "c"],
            virtual_nodes=12,
            status=RingStatus.COMMITTED,
        )
        arcs = ring.arcs()
        total = sum(arc.end - arc.start for arc in arcs)
        self.assertEqual(total, RING_SPACE)
        intervals = sorted((arc.start, arc.end) for arc in arcs)
        self.assertEqual(intervals[0][0], 0)
        self.assertEqual(intervals[-1][1], RING_SPACE)
        for (start, end), (next_start, _) in zip(intervals, intervals[1:]):
            self.assertEqual(end, next_start)

    def test_route_is_stable_and_owner_exists(self):
        ring = RingSnapshot.from_members(
            generation=2,
            fence_epoch=2,
            created_at_ms=10,
            reason="test",
            members=["a", "b"],
            virtual_nodes=8,
            status=RingStatus.COMMITTED,
        )
        for index in range(100):
            key = f"key-{index}"
            decision = ring.route(key)
            self.assertEqual(decision.generation, 2)
            self.assertEqual(decision.fence_epoch, 2)
            self.assertIn(decision.owner, {"a", "b"})
            self.assertTrue(decision.arc.contains(decision.key_hash))
            self.assertEqual(ring.route(key).owner, decision.owner)

    def test_overlay_detects_owner_changes(self):
        key_hash = 123_456_789
        old_ring = RingSnapshot(
            generation=1,
            fence_epoch=1,
            created_at_ms=0,
            reason="old",
            tokens=(TokenSpec("old-token", key_hash, "old-node"),),
            status=RingStatus.COMMITTED,
        )
        new_ring = RingSnapshot(
            generation=2,
            fence_epoch=2,
            created_at_ms=1,
            reason="new",
            tokens=(TokenSpec("new-token", key_hash, "new-node"),),
            status=RingStatus.DRAFT,
        )
        transfers = overlay_transfers(old_ring, new_ring)
        self.assertEqual(len(transfers), 2)
        self.assertTrue(all(item.source_node == "old-node" for item in transfers))
        self.assertTrue(all(item.target_node == "new-node" for item in transfers))
        covered = sum(item.range_end - item.range_start for item in transfers)
        self.assertEqual(covered, RING_SPACE)
        self.assertEqual(
            [(item.range_start, item.range_end) for item in transfers],
            [(0, 123_456_790), (123_456_790, RING_SPACE)],
        )

    def test_same_owner_overlay_has_no_transfer(self):
        token = TokenSpec("same-token", 42, "same-node")
        old_ring = RingSnapshot(1, 1, 0, "old", (token,), RingStatus.COMMITTED)
        new_ring = RingSnapshot(2, 2, 1, "new", (token,), RingStatus.DRAFT)
        self.assertEqual(overlay_transfers(old_ring, new_ring), [])

    def test_duplicate_positions_are_rejected(self):
        with self.assertRaises(ValueError):
            RingSnapshot(
                generation=1,
                fence_epoch=1,
                created_at_ms=0,
                reason="bad",
                tokens=(
                    TokenSpec("t1", 10, "a"),
                    TokenSpec("t2", 10, "b"),
                ),
            )


if __name__ == "__main__":
    unittest.main()
