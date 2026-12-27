#!/usr/bin/env python3
"""Tests for scripts/contract_allowance.py and the allowance in schemathesis.toml.

Stdlib unittest, no Schemathesis, no network. They pin that the 400 allowed for
PUT /paths/{pathId}/pool is exactly the documented problem type, and that the config
allows nothing else (a mutant that allows any 400 type, or any extra status, fails here).
"""
import json
import os
import re
import sys
import tomllib
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.normpath(os.path.join(HERE, "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
import contract_allowance as ca  # noqa: E402

# Schemathesis 4.28's default `expected-statuses` of positive_data_acceptance (the list in its
# failure message): the allowance for a documented operation is these plus 400, nothing more.
DEFAULT_EXPECTED = ["2xx", "401", "403", "404", "409", "429", "5xx"]


def problem(slug, base=ca.PROBLEM_BASE):
    return json.dumps({"type": base + slug, "title": "t", "status": 400}).encode()


class Refusal(unittest.TestCase):
    PROBLEM_JSON = "application/problem+json"

    def judge(self, status=400, ctype=PROBLEM_JSON, body=None, op="configurePool"):
        return ca.undocumented_refusal(op, status, ctype, problem("invalid-automation-binding") if body is None else body)

    def test_the_documented_refusal_is_allowed(self):
        self.assertIsNone(self.judge())
        self.assertIsNone(self.judge(ctype="application/problem+json; charset=utf-8"))

    def test_any_other_problem_type_is_not(self):
        for slug in ("invalid-wip-limit", "unknown-feed-mode", "malformed-request-body", "unknown-path-id",
                     "internal-error", "idempotency-key-invalid"):
            self.assertIn(slug, self.judge(body=problem(slug)), slug)

    def test_a_400_that_is_not_a_problem_is_not(self):
        self.assertIn("problem+json", self.judge(ctype="text/plain"))
        self.assertIn("problem+json", self.judge(ctype=None))
        self.assertIn("no problem `type`", self.judge(body=b"not json"))
        self.assertIn("no problem `type`", self.judge(body=b"{}"))
        self.assertIn("no problem `type`", self.judge(body=b"[]"))
        self.assertIn("unknown problem type", self.judge(body=problem("invalid-automation-binding", base="https://evil.example/")))

    def test_other_statuses_are_other_checks_business(self):
        for status in (200, 404, 409, 422, 500, 503):
            self.assertIsNone(self.judge(status=status, ctype="text/plain", body=b""), status)

    def test_other_operations_keep_their_own_allowance(self):
        self.assertIsNone(self.judge(op="enqueueWorkUnit", body=problem("invalid-pick-plan")))


class Config(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with open(os.path.join(ROOT, "schemathesis.toml"), "rb") as f:
            cls.cfg = tomllib.load(f)

    def allowance(self, operation_id):
        found = [o for o in self.cfg["operations"] if o.get("include-operation-id") == operation_id]
        self.assertEqual(len(found), 1, "exactly one [[operations]] entry for %s" % operation_id)
        return found[0]["checks"]["positive_data_acceptance"]["expected-statuses"]

    def test_configure_pool_allows_the_defaults_plus_400_and_nothing_else(self):
        self.assertEqual(sorted(self.allowance("configurePool")), sorted(DEFAULT_EXPECTED + ["400"]))

    def test_no_entry_allows_a_status_class_the_defaults_do_not_already(self):
        # 4xx / 400-499 / 3xx / 1xx wildcards would hide any other refusal.
        for op in self.cfg["operations"]:
            for status in op["checks"]["positive_data_acceptance"]["expected-statuses"]:
                self.assertNotIn(status, ("4xx", "3xx", "1xx", "*"), op["include-operation-id"])

    def test_every_allowed_slug_is_documented_on_the_operation(self):
        with open(os.path.join(ROOT, "apis", "openapi.yaml")) as f:
            spec = f.read()
        for op_id, slugs in ca.DOCUMENTED_POSITIVE_400.items():
            op = re.search(r"operationId: %s\n(.*?)\n  /" % re.escape(op_id), spec, re.S)
            self.assertIsNotNone(op, op_id)
            resp = re.search(r'"400":\n(.*?)\n        "\d{3}":', op.group(1), re.S)
            self.assertIsNotNone(resp, "%s declares no 400" % op_id)
            four_hundred = resp.group(1)
            for slug in slugs:
                self.assertIn("`%s`" % slug, four_hundred, "%s is not named in the 400 of %s" % (slug, op_id))

    def test_configure_pool_is_the_only_operation_narrowed_here(self):
        self.assertEqual(set(ca.DOCUMENTED_POSITIVE_400), {"configurePool"})
        self.assertIn("configurePool", [o["include-operation-id"] for o in self.cfg["operations"]])


if __name__ == "__main__":
    unittest.main()
