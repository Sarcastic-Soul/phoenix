"""Step types, and validation of submitted workflows.

A workflow is a list of named step types plus one input object, e.g.

    {"id": "tx-1", "steps": ["debit", "credit", "notify"],
     "input": {"from": "acct-01", "to": "acct-02", "amount": 25}}

Each step type is a pure function from the input to one ledger change. Steps
never talk to the network themselves: the worker sends the change to the
ledger with the step's idempotency key and fencing token. Keeping steps pure
means all the retry and fencing logic lives in one place.

Everything a client sends is checked here before it reaches the store, so a
bad submission gets one clear error message.
"""

import random
import re
import uuid
from typing import Any, Callable, Dict, List, Tuple

from phoenix import ledger

MAX_STEPS = 20
MAX_AMOUNT = 1_000
_ID_PATTERN = re.compile(r"^[A-Za-z0-9._-]{1,64}$")


class InvalidWorkflow(Exception):
    """A submitted workflow failed validation. The message says why."""


def _debit(data: Dict[str, Any]) -> Dict[str, Any]:
    return {"type": "debit", "account": data["from"],
            "amount": data["amount"]}


def _credit(data: Dict[str, Any]) -> Dict[str, Any]:
    return {"type": "credit", "account": data["to"],
            "amount": data["amount"]}


def _notify(data: Dict[str, Any]) -> Dict[str, Any]:
    return {"type": "notify",
            "message": (f"moved {data['amount']} from {data['from']} "
                        f"to {data['to']}")}


# Step type name -> (function building the ledger change, input fields it
# needs).
STEP_TYPES: Dict[str, Tuple[Callable[[Dict[str, Any]], Dict[str, Any]],
                            Tuple[str, ...]]] = {
    "debit": (_debit, ("from", "amount")),
    "credit": (_credit, ("to", "amount")),
    "notify": (_notify, ("from", "to", "amount")),
}


def build_op(step: str, data: Dict[str, Any]) -> Dict[str, Any]:
    """Returns the ledger change for one step.

    Raises:
        InvalidWorkflow: If the step type is unknown.
    """
    if step not in STEP_TYPES:
        raise InvalidWorkflow(f"unknown step type {step!r}")
    return STEP_TYPES[step][0](data)


def idempotency_key(workflow_id: str, idx: int) -> str:
    """The key the ledger uses to apply one step's effect at most once."""
    return f"{workflow_id}/{idx}"


def validate(submission: Any) -> Tuple[str, List[str], Dict[str, Any]]:
    """Checks a submitted workflow and fills in a default id.

    Args:
        submission: The parsed JSON body sent by a client.

    Returns:
        (workflow_id, step_names, input).

    Raises:
        InvalidWorkflow: With a message naming the first problem found.
    """
    if not isinstance(submission, dict):
        raise InvalidWorkflow("workflow must be a JSON object")
    unknown_fields = set(submission) - {"id", "steps", "input"}
    if unknown_fields:
        raise InvalidWorkflow(
            f"unknown fields: {', '.join(sorted(unknown_fields))}")
    workflow_id = _check_id(submission.get("id"))
    steps = _check_steps(submission.get("steps"))
    data = _check_input(submission.get("input"), steps)
    return workflow_id, steps, data


def _check_id(workflow_id: Any) -> str:
    """Returns the id, or a fresh one if none was given."""
    if workflow_id is None:
        return f"wf-{uuid.uuid4().hex[:12]}"
    if not isinstance(workflow_id, str) or not _ID_PATTERN.fullmatch(
            workflow_id):
        raise InvalidWorkflow(
            "id must be 1-64 characters: letters, digits, '.', '_' or '-'")
    return workflow_id


def _check_steps(steps: Any) -> List[str]:
    if not isinstance(steps, list) or not steps:
        raise InvalidWorkflow("steps must be a non-empty list")
    if len(steps) > MAX_STEPS:
        raise InvalidWorkflow(f"at most {MAX_STEPS} steps are allowed")
    for step in steps:
        if not isinstance(step, str) or step not in STEP_TYPES:
            raise InvalidWorkflow(
                f"unknown step type {step!r}; known types: "
                f"{', '.join(sorted(STEP_TYPES))}")
    if len(set(steps)) != len(steps):
        # A step name is a checkpoint; two with one name would be ambiguous.
        raise InvalidWorkflow("step names must be unique")
    if ("debit" in steps) != ("credit" in steps):
        # Money only moves in pairs, so the books always balance once a
        # workflow finishes. A lone debit would make money vanish.
        raise InvalidWorkflow("debit and credit must be used together")
    if "debit" in steps and steps.index("debit") > steps.index("credit"):
        raise InvalidWorkflow("debit must come before credit")
    return steps


def _check_input(data: Any, steps: List[str]) -> Dict[str, Any]:
    """Checks that the input has exactly the fields the steps use."""
    if not isinstance(data, dict):
        raise InvalidWorkflow("input must be a JSON object")
    needed = {field for step in steps for field in STEP_TYPES[step][1]}
    missing = needed - set(data)
    if missing:
        raise InvalidWorkflow(
            f"input is missing: {', '.join(sorted(missing))}")
    unknown = set(data) - needed
    if unknown:
        # Only fields a step uses are kept, so nothing unchecked (huge or
        # deeply nested values) is stored or sent on.
        raise InvalidWorkflow(
            f"input has unknown fields: {', '.join(sorted(unknown)[:5])}")
    _check_input_values(data)
    return data


def _check_input_values(data: Dict[str, Any]) -> None:
    for field in ("from", "to"):
        if field in data and (not isinstance(data[field], str) or
                              data[field] not in ledger.DEFAULT_ACCOUNTS):
            raise InvalidWorkflow(
                f"{field} must be a known account, e.g. acct-01; "
                f"got {data[field]!r}")
    if "from" in data and "to" in data and data["from"] == data["to"]:
        raise InvalidWorkflow("from and to must be different accounts")
    if "amount" in data:
        amount = data["amount"]
        if (not isinstance(amount, int) or isinstance(amount, bool)
                or not 0 < amount <= MAX_AMOUNT):
            raise InvalidWorkflow(
                f"amount must be a whole number from 1 to {MAX_AMOUNT}")


def sample_transfers(count: int, seed: Any = None, prefix: str = "transfer",
                     start: int = 1) -> List[Dict[str, Any]]:
    """Makes random but valid transfer workflows for demos and chaos runs.

    Args:
        count: How many to make.
        seed: Seed for the random choices, so a run can be repeated.
        prefix: Workflow id prefix.
        start: Number of the first workflow, so batches get unique ids.
    """
    rng = random.Random(seed)
    accounts = sorted(ledger.DEFAULT_ACCOUNTS)
    transfers = []
    for number in range(start, start + count):
        source, target = rng.sample(accounts, 2)
        transfers.append({
            "id": f"{prefix}-{number:04d}",
            "steps": ["debit", "credit", "notify"],
            "input": {"from": source, "to": target,
                      "amount": rng.randint(1, 100)},
        })
    return transfers
