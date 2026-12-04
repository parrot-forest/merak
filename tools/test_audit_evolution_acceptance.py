"""显式阶段验收选择不改变原需求或默认完整审计范围。"""
import copy
import unittest
from audit_evolution_acceptance import select_tasks


class AcceptanceSelectionTest(unittest.TestCase):
    def setUp(self):
        self.rules = {"tasks": [dict(id="T13-20", decision="verified"), dict(id="T13-21", decision="pending")]}

    def test_default_audit_keeps_pending_requirements(self):
        self.assertEqual(self.rules["tasks"], select_tasks(self.rules, []))

    def test_explicit_selection_does_not_mutate_the_full_requirement_source(self):
        before = copy.deepcopy(self.rules)
        self.assertEqual([self.rules["tasks"][0]], select_tasks(self.rules, ["T13-20"]))
        self.assertEqual(before, self.rules)

    def test_unknown_task_is_rejected_instead_of_ignored(self):
        with self.assertRaisesRegex(ValueError, "Unknown or duplicate"): select_tasks(self.rules, ["T13-22"])

    def test_repeated_selection_cannot_multiply_verified_task_counts(self):
        with self.assertRaisesRegex(ValueError, "Unknown or duplicate"): select_tasks(self.rules, ["T13-20", "T13-20"])

    def test_explicit_order_does_not_rewrite_authoritative_requirement_order(self):
        self.assertEqual(self.rules["tasks"], select_tasks(self.rules, ["T13-21", "T13-20"]))


if __name__ == "__main__": unittest.main()
