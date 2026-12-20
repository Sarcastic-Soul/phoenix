"""The invariants that define "PHOENIX worked", checked after a run.

These are the claims the project makes, written as code:

1. Every submitted workflow finished, and none failed.
2. No step's side effect was applied more than once.
3. Every finished step has its side effect applied exactly once.
4. Money is conserved: the ledger's total equals the starting total.

`check` takes the coordinator's /state and the ledger's /audit and returns
one result per invariant, so the CLI and the chaos verifier report the same
way.
"""

from typing import Any, Dict, List, NamedTuple


class Result(NamedTuple):
    """The outcome of one invariant check."""
    name: str
    ok: bool
    detail: str


def check(state: Dict[str, Any], ledger_audit: Dict[str, Any]) -> List[Result]:
    """Checks every invariant.

    Args:
        state: The coordinator's /state reply.
        ledger_audit: The ledger's /audit reply.

    Returns:
        One Result per invariant, in a fixed order.
    """
    counts = state["counts"]
    total_workflows = sum(counts.values())
    results = [
        Result("all workflows completed",
               counts["RUNNING"] == 0 and counts["FAILED"] == 0,
               f"{counts['COMPLETED']}/{total_workflows} completed, "
               f"{counts['RUNNING']} running, {counts['FAILED']} failed"),
    ]

    duplicates = ledger_audit["applied_more_than_once"]
    if duplicates:
        worst = ", ".join(f"{d['key']} x{d['times']}" for d in duplicates[:5])
        detail = f"{len(duplicates)} keys applied twice or more: {worst}"
    else:
        detail = "every effect applied at most once"
    results.append(Result("no effect applied twice", not duplicates, detail))

    done_steps = state["done_steps"]
    applied = ledger_audit["applied_keys"]
    results.append(Result(
        "every finished step applied once",
        done_steps == applied,
        f"{done_steps} finished steps, {applied} distinct effects applied"))

    total, expected = (ledger_audit["total_balance"],
                       ledger_audit["expected_total"])
    results.append(Result(
        "money conserved", total == expected,
        f"ledger total {total}, expected {expected}"))
    return results


def format_table(results: List[Result]) -> str:
    """Renders results as aligned PASS/FAIL lines."""
    width = max(len(r.name) for r in results)
    lines = [f"  {'PASS' if r.ok else 'FAIL'}  {r.name:<{width}}  {r.detail}"
             for r in results]
    return "\n".join(lines)
