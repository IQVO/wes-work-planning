"""Schemathesis hooks for scripts/contract-test.sh.

The resource-creation POST of this service (POST /paths/{pathId}/work-units)
sits behind the Idempotency-Key middleware (ADR-0022), which is enforced in
every deployment now that Postgres is the only runtime (ADR-0044). The OpenAPI
document gives the parameter no per-request value, so Schemathesis would send
the SAME key with DIFFERENT bodies and rightly get 422
`idempotency-key-reused`. A real client sends a fresh UUID per logical submit;
this hook does the same for every request that carries the header. A request
that deliberately omits the header (negative testing of the required
parameter) is left alone and must still be answered 400.

Second hook: Schemathesis 4.28 re-runs a fuzzing example that was generated as
a "Positive test case" with its generation mode flipped to NEGATIVE (the
mutation shrank to nothing, so the data is still schema-valid: a path that
matches the PathId pattern, a date-time that jsonschema and jsonschema_rs both
accept). Against an EMPTY Postgres the first such request creates the work
unit (201, correct for valid data) and `negative_data_rejection` then reports
"API accepted schema-violating request / Invalid component: positive test
case"; against a populated database the same request is a 409 and passes, so
the failure depended on the state the run started from. Cases whose own phase
description says they are positive are put back in POSITIVE mode before the
call; real negative cases (any other description) are untouched.

A key the schema forbids (negative testing) is not replaced by a UUID either: that would make the request valid
while Schemathesis still expects a refusal.
"""

import os
import sys
import uuid

import schemathesis
from schemathesis.generation.modes import GenerationMode

# The hooks file is loaded by path: its sibling module is found through the same directory.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import contract_allowance  # noqa: E402

_POSITIVE_DESCRIPTION = "Positive test case"


HEADER = "Idempotency-Key"
# The schema of the IdempotencyKey parameter in apis/openapi.yaml limits only the length.
MAX_KEY_LENGTH = 128
# Forbidden by the schema, and still forbidden after HTTP trims the value.
FORBIDDEN_KEY = "a" * (MAX_KEY_LENGTH + 1)


def valid_key(key):
    return 1 <= len(key) <= MAX_KEY_LENGTH


@schemathesis.hook
def before_call(ctx, case, **kwargs):
    if case.headers and HEADER in case.headers:
        key = case.headers[HEADER]
        if valid_key(key):
            case.headers[HEADER] = str(uuid.uuid4())
        elif valid_key(key.strip(" \t")):
            # HTTP drops the surrounding white space, so the server would see a valid key.
            case.headers[HEADER] = FORBIDDEN_KEY
    meta = case.meta
    if (
        meta is not None
        and meta.generation.mode.is_negative
        and getattr(meta.phase.data, "description", None) == _POSITIVE_DESCRIPTION
    ):
        meta.generation.mode = GenerationMode.POSITIVE
    return None


@schemathesis.check
def documented_validation_refusal(ctx, response, case):
    """Narrow the per-operation 400 allowance of schemathesis.toml to the documented refusal.

    schemathesis.toml lets positive data of configurePool answer 400 (the schema cannot say
    "not blank after trimming"); this check fails such a 400 unless it is the documented
    problem type (scripts/contract_allowance.py). Negative cases are not judged: a 400 is
    their expected answer.
    """
    meta = case.meta
    if meta is None or not meta.generation.mode.is_positive:
        return None
    why = contract_allowance.undocumented_refusal(
        case.operation.definition.raw.get("operationId"),
        response.status_code,
        response.headers.get("content-type", [None])[0],
        response.content,
    )
    if why:
        raise AssertionError(why)
    return None
