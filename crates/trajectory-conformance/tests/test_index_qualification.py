"""A Stage N verdict requires the smoke dispositions and both same-build history budgets."""
import unittest

from lance_index_trials import scored_record


class IndexQualification(unittest.TestCase):
    def setUp(self):
        self.smoke = {f"I{n:02}": {"status": "trial passed"} for n in range(1, 20)}
        for key, status in (("I06", "disabled"), ("I12", "disabled"), ("I18", "deferred")):
            self.smoke[key]["status"] = status
        self.smoke["I02"] = {"status": "partial", "trial": "Q02"}
        self.smoke["I03"] = {"status": "partial", "trial": "Q03",
                             "verified_orders": ["newest runs", "oldest runs", "newest roots", "oldest roots"]}
        self.point = dict(traces=21, history_multiplier=10, within_planning_budget=True)
        self.ordered = dict(history_multiplier=10, within_read_budget=True)

    def test_score_uses_both_phases_without_mutating_smoke(self):
        matrix, gates = scored_record(self.smoke, self.point, self.ordered)
        self.assertEqual([], gates)
        self.assertEqual("trial passed", matrix["I02"]["status"])
        self.assertEqual("partial", self.smoke["I02"]["status"])

    def test_missing_history_and_incomplete_evidence_keep_gate_open(self):
        del self.smoke["I14"]
        self.smoke["I16"]["status"] = "disabled"
        self.smoke["I03"]["verified_orders"] = ["newest runs"]
        _, gates = scored_record(self.smoke, None, self.ordered)
        self.assertEqual(["I02 partial", "I03 partial", "I14 missing", "I16 disabled"], gates)

    def test_history_misses_are_visible(self):
        self.point["within_planning_budget"] = self.ordered["within_read_budget"] = False
        _, gates = scored_record(self.smoke, self.point, self.ordered)
        self.assertEqual(["I02 budget missed", "I03 budget missed"], gates)
