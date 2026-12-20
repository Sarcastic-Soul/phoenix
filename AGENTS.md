# Agent instructions for PHOENIX

Entry for Code Olympics Winter 2026, Endurance lane. Deadline: 21 Dec 2026, 18:00 UTC. Code freeze target: 15:00 UTC the same day.

## Rules that must hold

- **Python 3.10+, standard library only.** No pip packages, no Docker requirement. Judges run it from a fresh clone on macOS, Windows or Linux.
- One start command: `python3 -m phoenix demo`. Tests: `python3 -m unittest discover -s tests -v`. Lint (CI): `pylint phoenix` and `pylint tests --disable=missing-function-docstring,missing-class-docstring,consider-using-with`.
- Never claim "exactly once". The guarantee is at-least-once execution, effectively-once effects.
- Bad input (malformed JSON, unknown steps, huge payloads) must give a clear error, never a stack trace.
- Commit small and often: the contest wants the history to show the build.
- No AI co-author trailers or "generated with" lines in commits or PRs.
- Docs in plain English.

## Plan (checkpoints, riskiest first)

1. Process control, SQLite store, happy path; CI on 3 OSes.
2. Crash recovery: leases, heartbeats, recovery on restart, fencing tokens; crash-point tests.
3. Ledger (side-effect service): fencing check, idempotency dedup, attempt log.
4. Chaos verifier: seeded kills, invariant checks, `--unsafe dedup|fencing|all` must FAIL, each guard on its own fault.
5. Dashboard, README, DESIGN.md, demo video.

Cut first if short on time: Docker, DAG branches, killing the ledger, dashboard animation, extra workflow types, the stall fault.
