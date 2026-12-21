"""Regression coverage for the Semgrep/GitHub reporting boundary."""

import copy
import unittest

from semgrep_sarif import filter_inline_suppressions


class FilterInlineSuppressionsTest(unittest.TestCase):
    def test_only_active_inline_suppressions_are_removed(self):
        kept = [
            {"ruleId": "unsuppressed", "level": "error"},
            {"ruleId": "empty", "suppressions": []},
            {"suppressions": [{"kind": "external"}]},
            {"suppressions": [{"kind": "inSource", "status": "rejected"}]},
            {"suppressions": [{"kind": "inSource", "status": "underReview"}]},
        ]
        removed = [
            {"suppressions": [{"kind": "inSource"}]},
            {"suppressions": [{"kind": "inSource", "status": "accepted"}]},
        ]
        report = {"version": "2.1.0", "runs": [
            {"tool": {"driver": {"name": "Semgrep OSS"}}, "results": kept + removed},
            {"tool": {}, "results": []},
        ]}
        expected = copy.deepcopy(report)
        expected["runs"][0]["results"] = copy.deepcopy(kept)
        self.assertEqual(filter_inline_suppressions(report), 2)
        self.assertEqual(report, expected)
        self.assertEqual(filter_inline_suppressions(report), 0)


if __name__ == "__main__":
    unittest.main()
