"""Unit tests for the release gate decision. Run: python3 -m unittest discover -s scripts"""

import unittest

from release_gate import evaluate


class EvaluateTest(unittest.TestCase):
    def test_passes_when_burn_is_at_or_under_the_limit(self):
        passed, summary = evaluate({"withinSlo": 990, "late": 10}, max_burn=1.0)
        self.assertTrue(passed)
        self.assertEqual(summary["burn_rate"], 1.0)

    def test_fails_when_burn_is_over_the_limit(self):
        passed, summary = evaluate({"withinSlo": 950, "late": 50}, max_burn=2.0)
        self.assertFalse(passed)
        self.assertEqual(summary["burn_rate"], 5.0)
        self.assertIn("> 2.0x", summary["reason"])

    def test_fails_without_enough_events(self):
        passed, summary = evaluate({"withinSlo": 10, "late": 0}, max_burn=2.0, min_events=300)
        self.assertFalse(passed)
        self.assertIn("only 10", summary["reason"])

    def test_missing_counts_fail_rather_than_pass(self):
        passed, _ = evaluate({}, max_burn=2.0)
        self.assertFalse(passed)


if __name__ == "__main__":
    unittest.main()
