# PHOENIX design notes

This file walks through every place a crash can land and what keeps the result right. The short version is in the [README](README.md).

## The pieces of state

| Where | What | Survives a crash because |
|---|---|---|
| `coordinator.db` | workflows, steps (status, lease owner, lease expiry, fencing token, attempts), events, the token counter | SQLite WAL, `synchronous=FULL`, each change one `BEGIN IMMEDIATE` transaction |
| `ledger.db` | balances, each idempotency key's saved result, the highest token seen per key, every attempt | same; the balance change and the saved result commit together |
| worker memory | the one step it is doing | nothing; it is meant to be lost, and the lease brings the step back |
| supervisor memory | child processes, ports | ports are written to `cluster.json`; children exit if the supervisor dies |

## One step, start to finish

1. **Claim.** A worker asks the coordinator for work. In one transaction the coordinator finds the next runnable step (a pending step, or a leased one whose lease has expired), bumps the global token counter, and records the lease: owner, expiry (now + 3 s), token, attempt number.
2. **Heartbeat.** While working, the worker extends its lease every second. A heartbeat with an old token is refused, which tells the worker it has been replaced.
3. **Effect.** The worker sends `apply(key, token, op)` to the ledger. In one transaction the ledger: refuses the call if it has already seen a *newer* token for this key (**fencing**); returns the saved result if the key was already applied (**dedup**); otherwise applies the change, saves the result, and records the token.
4. **Complete.** The worker reports `complete(step, token, result)`. The coordinator accepts it only if the token is the step's current token, then marks the step done and moves the workflow on, in one transaction. The same completion sent twice is accepted twice, with no second change.

## Every crash window

"Redo" below means: the lease expires, another worker (or the same one, restarted) claims the step with a bigger token, and runs it again.

| # | Who dies, and when | What happens next | Why it stays right | Tested by |
|---|---|---|---|---|
| 1 | Worker, after claiming, before calling the ledger | Redo | Nothing was applied yet; the redo is the first real effect | crash matrix `*:before` |
| 2 | Worker, after the ledger applied, before reporting | Redo calls the ledger again | **Dedup**: same key, so the saved result comes back and no money moves | crash matrix `*:after`; chaos |
| 3 | Worker, after the coordinator accepted its report | Nothing to redo | The step is done in the database; the restarted worker claims something else | chaos |
| 4 | Worker freezes past its lease; the replacement reaches the ledger first | The zombie wakes and calls the ledger | **Fencing**: the ledger has seen the bigger token for this key and answers STALE; the zombie drops the step | `test_worker.ZombieTest`; `--stall` |
| 5 | Worker freezes; the zombie reaches the ledger first | Replacement calls the ledger | **Dedup**: the replacement gets the zombie's saved result. The zombie's report is refused by the coordinator (old token) | `test_ledger` zombie-first test; `test_store` stale completion |
| 6 | Coordinator, mid-transaction | Workers get connection errors and retry with backoff | SQLite rolls the half-done transaction back; the supervisor restarts the coordinator, which reads the database and goes on | chaos (coordinator kills) |
| 7 | Coordinator, after committing a claim, before replying | The claiming worker never hears about it | The lease simply expires and the step is redone (window 1) | chaos |
| 8 | Coordinator, after committing a completion, before replying | The worker retries the same report | Completion is idempotent for the current token: accepted again, nothing changes | `test_store` repeated completion |
| 9 | Ledger, mid-transaction | The worker retries the same call | The rollback means nothing was applied; the retry applies it once | chaos (ledger kills) |
| 10 | Ledger, after committing, before replying | The worker retries the same call | **Dedup** returns the saved result | chaos (ledger kills) |
| 11 | Coordinator down for longer than a lease | Heartbeats fail meanwhile; when it is back, those leases have expired | Steps are taken over with bigger tokens: wasted work, but windows 4 and 5 keep it safe | chaos |
| 12 | Supervisor (`kill -9`) | Every child notices within about a second and exits | Each child checks on its parent; `cluster.json` is detected as stale by its pid; the next `up` takes over the leftover lock and recovers from the databases | `test_cli` supervisor kill test |
| 13 | Same workflow submitted twice | Second submit returns "already exists" | Submit is idempotent by workflow id; the same id with different input is a 409 | `test_store` submit tests |

## Why both dedup and fencing

Dedup alone keeps these transfers correct in every window above. Fencing adds protection for effects that are **not** safe to replay, and it makes zombies visible ("7 zombie writes fenced off" in the chaos report). Fencing alone is not enough: in window 5 the zombie arrives first, and the ledger has no newer token to compare against yet. The mutation round showed this directly: with dedup off and fencing on, stalls still produced double-applied keys.

## The audit, and why it does not trust the ledger

The ledger counts its own effects, so a check like "no key applied twice" depends on the ledger's bookkeeping being right. So two checks work from the coordinator's side instead:

- **Effects match finished steps:** the set of keys the ledger applied must equal the set of steps the coordinator marked done. This catches a lost effect and a stray one, even when their counts cancel out.
- **Every balance is right:** for every account, the starting balance plus the finished credits minus the finished debits (using the coordinator's own copy of each workflow's input) must equal the ledger's balance. This catches money moved twice, moved the wrong way, or to the wrong account, even when the total still adds up.

## Security model (small, on purpose)

Services listen on 127.0.0.1 only. The supervisor makes a random token for each run and passes it to its children through their environment. The worker-only routes (`/claim`, `/heartbeat`, `/complete`, `/fail`) and the ledger's `/apply` refuse any call without it. Read-only routes and `/workflows` stay open, so the dashboard and the CLI need no setup. Workflows are checked strictly before they are stored: known steps only, debit and credit always together (debit first, so money is never destroyed), known accounts, amounts from 1 to 1000, no unknown fields.

## What was cut

Docker packaging, branching workflows (DAGs), more step types, and a replicated coordinator. Each would add surface area without changing what the demo shows.
