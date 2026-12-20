# PHOENIX design notes

This file walks through every place a crash can land and what keeps the result right. The short version is in the [README](README.md).

## The pieces of state

| Where | What | Survives a crash because |
|---|---|---|
| `coordinator.db` | workflows, steps (status, lease owner, lease expiry, fencing token, attempts), events, the token counter | SQLite WAL, `synchronous=FULL`, each change one `BEGIN IMMEDIATE` transaction |
| `ledger.db` | balances, each idempotency key's saved result, the highest token seen per key, each workflow's public status and the token that wrote it, every attempt | same; the balance change and the saved result commit together |
| worker memory | the one step it is doing | nothing; it is meant to be lost, and the lease brings the step back |
| supervisor memory | child processes, ports | ports are written to `cluster.json`; children exit if the supervisor dies |

## One step, start to finish

1. **Claim.** A worker asks the coordinator for work. In one transaction the coordinator finds the next runnable step (a pending step, or a leased one whose lease has expired), bumps the global token counter, and records the lease: owner, expiry (now + 3 s), token, attempt number.
2. **Heartbeat.** While working, the worker extends its lease every second. A heartbeat with an old token is refused, which tells the worker it has been replaced.
3. **Effect.** The worker sends `apply(key, token, op)` to the ledger. In one transaction the ledger: refuses the call if it has already seen a *newer* token for this key (**fencing**); returns the saved result if the key was already applied (**dedup**); otherwise applies the change, saves the result, and records the token.
4. **Status.** The worker sets the workflow's public status to "step N done", sending its token. This is a plain overwrite with no key. The ledger refuses it if the status it holds was written with a bigger token.
5. **Complete.** The worker reports `complete(step, token, result)`. The coordinator accepts it only if the token is the step's current token, then marks the step done and moves the workflow on, in one transaction. The same completion sent twice is accepted twice, with no second change.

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
| 14 | Ledger unreachable for more than 30 s | The worker gives up on the step | Its lease expires and the step is redone; dedup makes the redo safe if the first call did land | not tested directly: chaos restarts the ledger within a second. The redo follows the same path as windows 1 and 2 |
| 15 | A step keeps failing (5 errors) after its debit landed | The workflow is marked FAILED | Nothing is applied twice, but the transfer stays half-done: there is no compensation step. The audit reports FAILED | `test_store` failure tests |
| 16 | Worker freezes before its effect; a spare worker finishes the *whole* workflow; the zombie wakes up | The zombie calls the ledger for its step, then tries to set the status | **Fencing**: its token is older than the ones that wrote this key and the status, so both are refused. Without fencing, dedup still protects the money, but the late status write lands and the status goes back to "step 0 done" | guard table in `test_crash_points`; `test_ledger.StatusTest` |

## What the audit cannot see

- It checks that each effect's key exists and each balance is right, not the content of a notification.
- For the public status it checks only finished workflows, and only the step number.
- It counts workflows against accepted submissions; it does not compare their ids.
- It only sees the ledger. An effect on some other system would need its own check.
- Half-done work looks like an error: a transfer whose debit landed and whose credit has not yet makes money look missing. So when chaos runs out of settle time, the four checks that need a quiet system are skipped and the run reads UNSETTLED (exit 5), not FAIL. The checks that hold at every moment (nothing applied twice, no status gone backwards, every submission accounted for) are still judged, and any of them failing still makes it FAIL.

## Faults that are not injected

Chaos uses process kills (SIGKILL) and worker stalls. It does not drop, delay or duplicate network messages, skew clocks, fill disks, or kill the supervisor during a chaos run (a separate test does that). Restoring an older coordinator database would make fencing tokens go backwards against the ledger's memory, and steps would be refused as stale; PHOENIX assumes its database files are never rolled back. The ledger's dedup returns the saved result for a key without checking that the request is the same operation; keys are made by the coordinator, so this holds as long as only PHOENIX workers can call the ledger, which the run token enforces.

## Why both dedup and fencing

Each guard stops one fault the other cannot, and `--unsafe dedup` / `--unsafe fencing` show it:

- **Only dedup stops a redo after a crash** (window 2). The redo comes from a new lease, so it carries a *bigger* token than the first try. Fencing sees nothing wrong and lets it through. Dedup sees the key was already applied. With dedup off, money moves twice.
- **Only fencing stops a late overwrite** (window 16). The status write has no key: writing "step 2 done" twice is harmless, so there is nothing to dedup. What is wrong is the *order*. Tokens only go up, and step N+1 is leased only after step N finished, so a later step always carries a bigger token, and the ledger can refuse any write older than the one it holds. With fencing off, a zombie puts the status back to "step 0 done".

Fencing alone is also not enough for the money: in window 5 the zombie arrives first, and the ledger has no newer token to compare against yet. The mutation round showed this directly: with dedup off and fencing on, stalls still produced double-applied keys.

`tests/test_crash_points.py` runs the full table: both guards on, dedup off, and fencing off, each against a crash-after-effect and a freeze. Each guard off must fail exactly its own checks and no others.

## The audit, and why it does not trust the ledger

The ledger counts its own effects, so a check like "no key applied twice" depends on the ledger's bookkeeping being right. So two checks work from the coordinator's side instead:

- **Effects match finished steps:** the set of keys the ledger applied must equal the set of steps the coordinator marked done. This catches a lost effect and a stray one, even when their counts cancel out.
- **Every balance is right:** for every account, the starting balance plus the finished credits minus the finished debits (using the coordinator's own copy of each workflow's input) must equal the ledger's balance. This catches money moved twice, moved the wrong way, or to the wrong account, even when the total still adds up.

## Security model (small, on purpose)

Services listen on 127.0.0.1 only. The supervisor makes a random token for each run and passes it to its children through their environment. The worker-only routes (`/claim`, `/heartbeat`, `/complete`, `/fail`) and the ledger's `/apply` and `/status` refuse any call without it. Read-only routes and `/workflows` stay open, so the dashboard and the CLI need no setup. Workflows are checked strictly before they are stored: known steps only, debit and credit always together with the debit first (so the books balance once a workflow finishes), known accounts, amounts from 1 to 1000, no unknown fields.

## What was cut

Docker packaging, branching workflows (DAGs), more step types, and a replicated coordinator. Each would add surface area without changing what the demo shows.
