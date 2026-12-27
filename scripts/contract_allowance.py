"""The explicit contract-test allowance for refusals the OpenAPI document cannot state.

Why this exists. `PUT /paths/{pathId}/pool` refuses an `automationBindings[].id` that is
only white space with `400 invalid-automation-binding` (the domain trims, then refuses a
blank id). The schema accepts that body: "not blank after trimming" cannot be written as a
portable `pattern` (ECMA-262, Python `re` and Go disagree on U+0085, U+FEFF and
U+001C..U+001F, and a request pattern is an `oasdiff` ERR for the fleet's spec gate with no
per-repo waiver). So Schemathesis' positive-data check is told, per operation, to accept a
400 (schemathesis.toml), and THIS module narrows that allowance to the documented problem
types: a 400 of any other type, or one that is not `application/problem+json`, still fails.
It imports nothing from Schemathesis, so scripts/harness/test_contract_allowance.py can
test it, and the config, without the tool installed.

`DOCUMENTED_POSITIVE_400` is keyed by operationId; every slug in it must be named in that
operation's 400 description in apis/openapi.yaml (the test checks).
"""

import json

PROBLEM_BASE = "https://errors.wes-work-planning.warehouse-systems.dev/"

# A body the schema ACCEPTS can still get these 400s, and only these.
DOCUMENTED_POSITIVE_400 = {
    "configurePool": frozenset({"invalid-automation-binding"}),
}


def undocumented_refusal(operation_id, status, content_type, body):
    """Why a positive-data response is NOT the documented refusal, or None.

    Only a 400 on an operation listed above is judged; every other response is the business
    of the other checks (status conformance, not_a_server_error, schema conformance).
    """
    documented = DOCUMENTED_POSITIVE_400.get(operation_id)
    if documented is None or status != 400:
        return None
    if "application/problem+json" not in (content_type or "").lower():
        return "400 on %s is not application/problem+json (got %r)" % (operation_id, content_type)
    try:
        problem_type = json.loads(body)["type"]
    except (TypeError, ValueError, KeyError):
        return "400 on %s has no problem `type`" % operation_id
    if not isinstance(problem_type, str) or not problem_type.startswith(PROBLEM_BASE):
        return "400 on %s has an unknown problem type %r" % (operation_id, problem_type)
    slug = problem_type[len(PROBLEM_BASE):]
    if slug not in documented:
        return "400 %s on %s is not a documented refusal of a schema-valid body (documented: %s)" % (
            slug, operation_id, ", ".join(sorted(documented)))
    return None
