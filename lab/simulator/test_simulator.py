"""Offline contract checks. Run with python -m unittest discover -s lab/simulator."""
import json
import unittest
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import simulator


class SimulatorTest(unittest.TestCase):
    def test_demo_matches_the_purchase_rule_after_deduplication(self):
        # Crossing midnight catches incorrect bucketing by the second alone.
        anchor = datetime(2026, 12, 19, 0, 0, 10, tzinfo=timezone.utc)
        messages = list(simulator.demo_messages(anchor))
        self.assertEqual(len(messages), 24)
        self.assertEqual(messages, list(simulator.demo_messages(anchor)))

        seen = {}
        times = defaultdict(list)
        malformed = 0
        for key, raw in messages:
            try:
                event = json.loads(raw)
            except json.JSONDecodeError:
                malformed += 1
                continue
            self.assertEqual(key, event["user_id"])
            self.assertEqual(event["event_type"], "purchase")
            self.assertGreater(event["amount"], 0)
            self.assertTrue(event["event_time"].endswith("Z"))
            ts = datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))
            self.assertLess(ts, anchor)
            event_id = event["event_id"]
            if event_id in seen:
                self.assertEqual(seen[event_id], raw)
                continue
            seen[event_id] = raw
            case = key.split("-")[1]
            times[case].append(ts)
            if case == "price":
                self.assertGreater(event["amount"], 1500)

        self.assertEqual(malformed, 1)
        self.assertEqual(len(seen), 21)
        counts = {
            case: sorted(Counter(int(ts.timestamp()) // 10 for ts in stamps).values())
            for case, stamps in times.items()
        }
        self.assertEqual(counts, {
            "burst": [5], "duplicate": [4], "split": [2, 3], "late": [1, 5], "price": [1],
        })
        self.assertEqual(times["late"][-2] - times["late"][-1], timedelta(minutes=4))

    def test_live_noise_preserves_the_original_message_and_key(self):
        args = simulator.parse_args(["--duplicate-rate", "1", "--bad-every", "2"])
        now = datetime.now(timezone.utc)
        events = [simulator.make_event("u1", "view", now), simulator.make_event("u2", "purchase", now)]
        with patch.object(simulator, "stream_events", return_value=events):
            first, copy1, second, copy2, malformed = simulator.stream_messages(args)
        self.assertEqual((first, second), (copy1, copy2))
        self.assertEqual((first[0], second[0], malformed[0]), ("u1", "u2", "u2"))
        self.assertNotIn("amount", json.loads(first[1]))
        self.assertIn("amount", json.loads(second[1]))
        with self.assertRaises(json.JSONDecodeError):
            json.loads(malformed[1])

    def test_new_demo_window_does_not_reuse_old_ids(self):
        start = datetime(2026, 12, 19, tzinfo=timezone.utc)

        def identities(anchor):
            return {json.loads(v)["event_id"] for _, v in simulator.demo_messages(anchor)
                    if v != simulator.BAD_PAYLOAD}

        self.assertTrue(identities(start).isdisjoint(identities(start + timedelta(seconds=10))))
