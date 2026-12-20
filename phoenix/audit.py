"""The invariants that define "PHOENIX worked", checked after a run.

These are the project's claims, written as code. Two of them are worked out
from the coordinator's records alone, so they do not trust the ledger's own
bookkeeping:

1. Something was tested: at least one workflow exists, and (for chaos runs)
   every accepted submission is accounted for.
2. Every workflow completed, and none failed.
3. No step's side effect was applied more than once.
4. The ledger's applied effects are exactly the finished steps: no missing
   effect, no extra one.
5. Every account balance equals what the finished steps say it should be,
   computed from the coordinator's copy of each workflow's input.
6. Money is conserved: the total equals the starting total.
7. Every finished workflow's public status names its last step. A status
   that went backwards means a frozen worker overwrote newer data, which
   only fencing can stop (dedup cannot: a status write has no key).

Run the audit after work has finished. While steps are still in flight, an
effect can exist for a step that is not yet marked done, and checks 4 and 5
will say so.
"""

from typing import Any, Dict, List, NamedTuple, Optional, Set


class Result(NamedTuple):
    """The outcome of one invariant check.

    Attributes:
        name: The check's name, e.g. "money conserved".
        ok: True if the invariant holds.
        detail: One line of evidence.
        skipped: True if the check was not judged, because it only means
            something once no work is in flight.
    """
    name: str
    ok: bool
    detail: str
    skipped: bool = False


# Checks that only mean something once every workflow has finished. While
# a transfer is half done, its debit has landed and its credit has not, so
# money looks missing even though nothing is wrong.
NEEDS_QUIET = frozenset({
    "all workflows completed", "effects match finished steps",
    "every balance is right", "money conserved"})


def skip_unquiet(results: List[Result], running: int) -> List[Result]:
    """Marks the checks that need a quiet system as not judged.

    Args:
        results: Output of check(), taken while work was still in flight.
        running: How many workflows were still running.

    Returns:
        The same results, with every NEEDS_QUIET check skipped. The other
        checks hold at every moment, so they are still judged.
    """
    return [r._replace(ok=True, skipped=True,
                       detail=f"not judged: {running} workflows in flight")
            if r.name in NEEDS_QUIET else r
            for r in results]


def check(state: Dict[str, Any], ledger_audit: Dict[str, Any],
          export: List[Dict[str, Any]],
          expected_workflows: Optional[int] = None) -> List[Result]:
    """Checks every invariant.

    Args:
        state: The coordinator's /state reply.
        ledger_audit: The ledger's /audit reply.
        export: The coordinator's /export reply (every workflow).
        expected_workflows: How many workflows were accepted, if known.

    Returns:
        One Result per invariant, in a fixed order.
    """
    return [
        _something_tested(state, expected_workflows),
        _all_completed(state),
        _no_duplicates(ledger_audit),
        _effects_match_steps(ledger_audit, export),
        _balances_match(ledger_audit, export),
        _money_conserved(ledger_audit),
        _statuses_current(ledger_audit, export),
    ]


def _something_tested(state: Dict[str, Any],
                      expected: Optional[int]) -> Result:
    total = sum(state["counts"].values())
    if expected is None:
        return Result("workflows were checked", total > 0,
                      f"{total} workflows" if total else
                      "no workflows yet, so nothing was checked")
    return Result("every submission accounted for",
                  total == expected and total > 0,
                  f"{total} workflows found, {expected} were accepted")


def _all_completed(state: Dict[str, Any]) -> Result:
    counts = state["counts"]
    total = sum(counts.values())
    return Result("all workflows completed",
                  counts["RUNNING"] == 0 and counts["FAILED"] == 0,
                  f"{counts['COMPLETED']}/{total} completed, "
                  f"{counts['RUNNING']} running, {counts['FAILED']} failed")


def _no_duplicates(ledger_audit: Dict[str, Any]) -> Result:
    duplicates = ledger_audit["applied_more_than_once"]
    if not duplicates:
        return Result("no effect applied twice", True,
                      "every effect applied at most once")
    worst = ", ".join(f"{d['key']} x{d['times']}" for d in duplicates[:5])
    return Result("no effect applied twice", False,
                  f"{len(duplicates)} keys applied twice or more: {worst}")


def _finished_step_keys(export: List[Dict[str, Any]]) -> Set[str]:
    # Must match workflows.idempotency_key; kept local so the audit does not
    # depend on the code it is checking.
    return {f"{wf['id']}/{step['idx']}"
            for wf in export for step in wf["done_steps"]}


def _effects_match_steps(ledger_audit: Dict[str, Any],
                         export: List[Dict[str, Any]]) -> Result:
    expected = _finished_step_keys(export)
    applied = set(ledger_audit["applied_key_list"])
    missing = sorted(expected - applied)
    extra = sorted(applied - expected)
    if not missing and not extra:
        return Result("effects match finished steps", True,
                      f"{len(expected)} finished steps, each with its effect")
    detail = []
    if missing:
        detail.append(f"{len(missing)} finished steps have no effect "
                      f"(e.g. {', '.join(missing[:3])})")
    if extra:
        detail.append(f"{len(extra)} effects belong to no finished step "
                      f"(e.g. {', '.join(extra[:3])})")
    return Result("effects match finished steps", False, "; ".join(detail))


def _balances_match(ledger_audit: Dict[str, Any],
                    export: List[Dict[str, Any]]) -> Result:
    expected = dict(ledger_audit["starting_balances"])
    for workflow in export:
        data = workflow["input"]
        for step in workflow["done_steps"]:
            if step["name"] == "debit":
                expected[data["from"]] -= data["amount"]
            elif step["name"] == "credit":
                expected[data["to"]] += data["amount"]
    actual = ledger_audit["balances"]
    wrong = sorted(name for name in expected
                   if actual.get(name) != expected[name])
    if not wrong:
        return Result("every balance is right", True,
                      f"{len(expected)} accounts match their finished steps")
    examples = ", ".join(f"{name} is {actual.get(name)}, should be "
                         f"{expected[name]}" for name in wrong[:3])
    return Result("every balance is right", False,
                  f"{len(wrong)} accounts wrong: {examples}")


def _money_conserved(ledger_audit: Dict[str, Any]) -> Result:
    total, expected = (ledger_audit["total_balance"],
                       ledger_audit["expected_total"])
    return Result("money conserved", total == expected,
                  f"ledger total {total}, expected {expected}")


def _statuses_current(ledger_audit: Dict[str, Any],
                      export: List[Dict[str, Any]]) -> Result:
    statuses = ledger_audit["statuses"]
    finished = [wf for wf in export
                if wf["status"] == "COMPLETED" and wf["done_steps"]]
    wrong = []
    for workflow in finished:
        last = max(step["idx"] for step in workflow["done_steps"])
        if statuses.get(workflow["id"]) != last:
            wrong.append(f"{workflow['id']} shows step "
                         f"{statuses.get(workflow['id'])}, should be {last}")
    if not wrong:
        return Result("every status is current", True,
                      f"{len(finished)} finished workflows show their "
                      "last step")
    return Result("every status is current", False,
                  f"{len(wrong)} went backwards: {', '.join(wrong[:3])}")


def _mark(result: Result) -> str:
    if result.skipped:
        return "SKIP"
    return "PASS" if result.ok else "FAIL"


def format_table(results: List[Result]) -> str:
    """Renders results as aligned PASS/FAIL lines."""
    width = max(len(r.name) for r in results)
    lines = [f"  {_mark(r)}  {r.name:<{width}}  {r.detail}"
             for r in results]
    return "\n".join(lines)
