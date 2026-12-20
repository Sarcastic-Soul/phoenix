# PHOENIX

**Kill it. It finishes anyway.**

PHOENIX is a small durable workflow engine you can `kill -9` at any moment, plus a chaos verifier that kills it at random and then checks that no workflow was lost and no side effect was applied twice.

- **Lane:** Endurance (several parts that work together, runnable from a clean checkout)
- **Language:** Python 3.10+, standard library only. Nothing to install, no Docker.
- **Runs on:** Linux, macOS and Windows. CI runs every test on all three, on Python 3.10 and 3.13.
- **Demo video (2 min):** https://www.youtube.com/watch?v=Fd3n8xVwlls

![The PHOENIX dashboard during a demo run](docs/dashboard.png)

*The live dashboard partway through `demo`, with crashes and freezes injected and one worker killed by hand: 13 leases taken over, one late report refused. The audit after this run passed all 7 checks.*

**In short:**

- **What it is.** A supervisor, a coordinator (SQLite), workers and a ledger that moves money, each its own OS process, plus a chaos verifier. Every step gets a lease, an idempotency key and a fencing token.
- **What it shows.** Random `kill -9`s of any process, including the coordinator and the ledger, and the audit still passes: no transfer lost, no money moved twice.
- **Why you can trust the audit.** Turn off either of the ledger's two guards and it fails, each on its own kind of fault (`--unsafe dedup`, `--unsafe fencing`).
- **How to run it.** `python3 -m phoenix demo`. Nothing to install.

## Try it in two minutes

```sh
git clone https://github.com/Sarcastic-Soul/phoenix && cd phoenix
python3 -m phoenix demo                # Windows: py -m phoenix demo
```

`demo` starts the whole system (ledger, coordinator, 3 workers, each its own OS process) and sends it 40 money transfers spread over 20 seconds. While they flow:

- Open the **dashboard** link it prints. Every transfer, step, fencing token and retry is shown live.
- In a second terminal, run `python3 -m phoenix kill coordinator` (or `kill ledger`, `kill worker`). The coordinator restarts, logs how many leases were in flight, and the work carries on.

When the last transfer finishes, `demo` audits the result and stays up for more poking (Ctrl-C to stop).

Then let the chaos verifier do it for real:

```sh
python3 -m phoenix chaos --duration 30 --seed 7
```

```
chaos run, seed 7, 30s, ledger safe
  kills: 15 (workers 12, coordinator 2, ledger 1); coordinator recoveries: 3
  workflows: 90 submitted, settled in 19.6s
  leases taken over: 39, stale completions rejected: 1
  ledger: 270 applied, 21 duplicates caught, 7 zombie writes fenced off, 0 stale status writes fenced off

  PASS  every submission accounted for  90 workflows found, 90 were accepted
  PASS  all workflows completed         90/90 completed, 0 running, 0 failed
  PASS  no effect applied twice         every effect applied at most once
  PASS  effects match finished steps    270 finished steps, each with its effect
  PASS  every balance is right          10 accounts match their finished steps
  PASS  money conserved                 ledger total 10000, expected 10000
  PASS  every status is current         90 finished workflows show their last step
  PASS  no submission rejected          none rejected

PASS
```

Fifteen `kill -9`s in 30 seconds, including the coordinator and the ledger. All 90 transfers finished, and every balance is exactly right. (Timings and counts vary a little from run to run, because real processes race; the kill schedule and the workload are fixed by the seed.)

**A checker that never fails proves nothing**, so turn each safety off and watch it fail. The ledger has two guards, and each one is the only thing that stops one kind of fault:

```sh
# Dedup off. Every worker dies right after moving money, before reporting it.
python3 -m phoenix demo --exit --workflows 5 --unsafe dedup --crash-at debit:after
```

```
  FAIL  no effect applied twice       5 keys applied twice or more: transfer-0001/0 x2, ...
  FAIL  every balance is right        4 accounts wrong: acct-01 is 837, should be 935, ...
  FAIL  money conserved               ledger total 9722, expected 10000
FAIL
```

The step is redone, the money moves twice, and three separate checks catch it.

```sh
# Fencing off. Every worker freezes on its debit, loses its lease, and wakes
# up after a spare worker has finished the whole transfer.
python3 -m phoenix demo --exit --workflows 3 --workers 4 --unsafe fencing --stall-at debit
```

```
  FAIL  every status is current       3 went backwards: transfer-0001 shows step 0, should be 2, ...
FAIL
```

Here dedup still keeps the money right, but each zombie also writes the transfer's public status ("step 0 done"), and that write is a plain overwrite with no key to dedup on. It lands on top of the newer "step 2 done". With fencing on, the same run passes and the log says `fenced off by ledger on transfer-0001/0 debit (token 1 is old)`.

Each guard off is caught, and the exit code is 3. With no guard named, `--unsafe` turns both off.

## What it guarantees

**At-least-once execution, effectively-once effects.** A step may *run* more than once after a crash, but its *side effect* is applied once. PHOENIX never claims "exactly once": nobody can promise that once a process can die between doing something and recording it.

Every step attempt carries two things to the ledger (the service with side effects):

1. **An idempotency key**, `"<workflow>/<step>"`. The ledger saves each key's result in the same transaction as the change itself. A repeat gets the saved result and changes nothing. This is what the "applied once" guarantee rests on.
2. **A fencing token**, a number from a counter that only goes up, handed out with every lease. The ledger refuses a token older than one it has already seen for that key, and the coordinator refuses a completion that does not carry the step's current token. This stops a *zombie* (a worker that froze, lost its lease and woke up later) from acting after its replacement.

Each guard has its own job, and the tests show that neither can stand in for the other (`tests/test_crash_points.py` runs all six cells):

| | worker dies after the effect | worker freezes and wakes up late |
|---|---|---|
| both on | PASS | PASS |
| dedup off | **FAIL**: money moves twice | PASS |
| fencing off | PASS | **FAIL**: status goes backwards |

- **Dedup keeps the money right.** Moving money is keyed, so a repeat is a no-op. Fencing cannot do this: a crashed worker's redo carries a *newer* token, so fencing waves it through.
- **Fencing keeps overwrites in order.** After each step, the worker sets the transfer's public status, a plain overwrite like most `PUT` APIs. Writing it twice is harmless, so there is nothing to dedup; writing an *old* value late is not. Tokens only go up and each step is leased after the one before finished, so the ledger can refuse any status write older than the one it holds.

## How it works

```
                 python3 -m phoenix demo | up | chaos
                               |
                        +------v-----+   restarts anything that dies,
                        | supervisor |   on the same port
                        +------+-----+
         +---------------------+-------------------------+
  +------v------+  claim / heartbeat / complete   +------v-----+
  | coordinator |<--------------------------------| worker x N |
  | SQLite, WAL |    (lease + fencing token)      +------+-----+
  +-------------+                                        | apply(key, token, op)
   dashboard at /                                 +------v-----+
                                                  |   ledger   |
                                                  | SQLite, WAL|
                                                  +------------+
```

- **Coordinator.** All state lives in SQLite (WAL mode, `synchronous=FULL`, one `BEGIN IMMEDIATE` transaction per change), so a fresh process picks up exactly where the last one died. Workers *lease* a step for 3 seconds and keep it with heartbeats. An expired lease is taken over with a bigger token. On start-up it logs what recovery found.
- **Ledger.** Ten accounts holding 1000 each. It applies debits, credits and notifications, with the dedup and fencing checks above, and logs every attempt for the audit.
- **Workers.** They claim a step, do it, call the ledger and report back. While a service is down they retry with backoff and jitter. For testing they can crash or stall on purpose: at random (`--crash-after-effect P`, `--stall P`) or at one exact point (`--crash-at STEP:before|after`).
- **Supervisor.** Plays the part of systemd or Kubernetes: it starts every process and restarts any that dies.
- **Chaos verifier.** A seeded kill schedule plus a steady stream of new transfers, then a pause for the system to settle (`--settle-timeout`, default 90 s), then the audit. If time runs out first, the checks that only mean something on a quiet system (money conserved, balances, effects match) are skipped, the ones that hold at every moment (nothing applied twice, no status gone backwards) are still judged, and the run reads **UNSETTLED** instead of FAIL: too slow is not the same as wrong. The same seed gives the same kill schedule, the same transfers and the same worker faults, so a failure can be replayed. Exact counts still vary a little, because real processes race.

## The audit

After a run, all of these must hold. Two of them work out the right answer from the coordinator's records, so they do not trust the ledger's own bookkeeping.

| Check | What it catches |
|---|---|
| every submission accounted for | a workflow lost by a crash (or a run that tested nothing) |
| all workflows completed | work stuck forever, or failed |
| no effect applied twice | the same key applied more than once |
| effects match finished steps | a finished step with no effect, or an effect with no finished step |
| every balance is right | each account vs. what the finished steps say it should hold |
| money conserved | the ledger's total vs. the starting total |
| every status is current | a finished transfer whose public status went backwards (a zombie overwrote it) |

`python3 -m phoenix audit` runs them against a running system. `demo` and `chaos` run them at the end.

## Every failure window, tested

A transfer has three steps (debit, credit, notify), and a worker can die on either side of each side effect. `tests/test_crash_points.py` kills every worker at each of those six points and checks that the audit passes. It also runs the guard table above: each guard off, against each fault, must fail exactly the checks it should and no others. [DESIGN.md](DESIGN.md) walks through each window and what saves it.

## Commands

| Command | What it does |
|---|---|
| `demo` | fresh system, 40 transfers over 20 s, audit, stay up (`--over S` to change the pace; `--exit` sends them at once and stops after) |
| `up` | start the system and keep it running (`--fresh` to wipe old data) |
| `submit FILE` | send workflows from JSON (see `examples/`; `--count N` for copies) |
| `status` | progress and per-step attempts |
| `kill TARGET` | `kill -9` one process: `coordinator`, `ledger`, `worker-N`, or `worker` |
| `audit` | run the audit against the running system |
| `chaos` | random kills plus a workload, then the audit (`--seed`, `--duration`, `--settle-timeout`, `--unsafe [dedup\|fencing\|all]`) |

Fault flags for `demo`, `up` and `chaos`: `--crash-after-effect P`, `--stall P`, `--workers N`, `--seed N`, `--unsafe [GUARD]`; `demo` and `up` also take `--crash-at STEP:WHEN` and `--stall-at STEP`.

Exit codes: `0` OK, `1` error, `2` bad usage, `3` an invariant failed, `4` no running system, `5` chaos ran out of settle time with no safety check failed (UNSETTLED).

A workflow is JSON like `examples/transfer.json`:

```json
{"id": "transfer-example", "steps": ["debit", "credit", "notify"],
 "input": {"from": "acct-01", "to": "acct-02", "amount": 25}}
```

Bad input gets a clear one-line error, never a stack trace. Try the files in `examples/bad/`.

## Tests

```sh
python3 -m unittest discover -s tests -v      # 118 tests, about a minute
```

The real-process tests run side by side, since they mostly wait on leases. CI runs them on Linux, macOS and Windows with Python 3.10 and 3.13, and a separate job runs pylint (10/10, settings in `.pylintrc`).

- **Unit:** store, ledger, workflow rules, the audit (each check is shown a broken system it must fail on), and the HTTP layer (bad input, framing, the token).
- **In-process timing:** a slow step keeps its lease by heartbeat; a frozen zombie is fenced off by the ledger and drops its step.
- **Real processes:** clean, paced and faulty demos, the six-point crash matrix, the guard table, chaos safe (must pass), unsafe (must fail) and out of time (must read UNSETTLED), and every CLI command against a live system. One test `kill -9`s the supervisor and checks that no child process survives it.

The tests were themselves tested by mutation: small bugs were planted one at a time (no heartbeats, no fence check, an audit check that always passes, and so on), to check that at least one test fails for each.

## Main decisions

- **Standard library only.** Judges run it on a fresh clone with no setup. SQLite, `http.server` and `subprocess` are enough.
- **Real OS processes, real `kill -9`.** Threads that "pretend to crash" don't lose memory the way a killed process does. The supervisor uses `Popen.kill()` (SIGKILL, or TerminateProcess on Windows).
- **SQLite as the source of truth.** WAL plus `BEGIN IMMEDIATE` gives atomic, durable changes with one file and no server. The coordinator keeps nothing important in memory.
- **Dedup *and* fencing.** Dedup makes repeats harmless; fencing keeps overwrites in order. Each one alone fails a test the other passes (see the table above).
- **Leases with heartbeats, not a fixed time limit per step.** A slow step that is still alive keeps its work, and a dead one loses it within one lease.
- **Seeded chaos.** Random enough to find surprises, repeatable enough to debug them. A failed run prints the exact command to replay it.
- **Safety rails around the demo.** Internal routes need a per-run random token, so another program on the machine can't forge completions or move money. Services listen on 127.0.0.1 only. A lock file stops two systems sharing a data folder. Child processes exit by themselves if the supervisor dies.

## Limits (on purpose)

- **No compensation.** A workflow that fails for good after its debit stays half-applied: PHOENIX has no undo step (no saga). The audit reports it as FAILED, so it is never hidden.
- **Chaos injects process kills and worker stalls only.** No network delays, dropped replies, clock skew or disk faults.

- **One machine, one coordinator.** Durability comes from the disk, not from replication. Lose the disk and you lose the state.
- **Power loss is not tested.** `synchronous=FULL` is set for it, but `kill -9` never loses the OS page cache, so the tests can't show it.
- **Leases use wall-clock time.** A big clock jump could make leases expire early. That stays safe (the token checks still hold) but wastes work.
- **The ledger can only fence against tokens it has seen.** If the zombie calls first, its write is the newest one so far and is correct; the replacement's later write is then deduped (money) or wins (status).
- **The token keeps out other local programs, not someone who can read your processes' environment.**

## Prior art

The ideas are standard; PHOENIX makes them small enough to read in an afternoon, and shows them failing when switched off. Durable execution: Temporal, AWS Step Functions. Leases and fencing tokens: Martin Kleppmann, *How to do distributed locking* (2016). Breaking things on purpose to test them: Jepsen, Netflix's Chaos Monkey.

## How AI tools were used

PHOENIX was built with Claude Code (Anthropic's coding agent) as a pair programmer, inside the contest window.

- **Choosing what to build.** I picked the Endurance lane. Claude then ran a brainstorm with several agents, each looking from a different angle (judging fit, demo, technical risk), and we picked PHOENIX from the shortlist.
- **Writing the code.** Claude wrote most of the code and tests under my direction, in small commits. I set the rules (standard library only, plain-English docs, never claim "exactly once") and checked the results.
- **Reviewing it.** We used AI agents as reviewers in rounds: four in parallel (protocol correctness, processes and platforms, hostile input, tests and claims), then a regression round after the fixes, then judging agents that scored it against the contest rubric. Every finding was checked with a test or a command before it was fixed. The mutation testing above came from one of those reviewers.
- **The demo video.** Claude wrote the script and the slides, and a tool drove a real terminal and the live dashboard to record it. The narration is a text-to-speech voice (Kokoro), not a person.

Every claim in this README is backed by a test or a command you can run yourself.
