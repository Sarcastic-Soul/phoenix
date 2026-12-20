# PHOENIX

**Kill it. It finishes anyway.**

A small durable workflow engine you can `kill -9` at any moment, plus a chaos verifier that kills it at random and then checks that no workflow was lost and no side effect was applied twice.

> Status: work in progress during Code Olympics Winter 2026 (Dec 18–21). This README grows with the build.

- **Lane:** Endurance
- **Language:** Python 3.10+, standard library only. Nothing to install.

## Run it

```sh
python3 -m phoenix --version      # Windows: py -m phoenix --version
python3 -m unittest discover -s tests -v
```

The full demo (`python3 -m phoenix demo`) and the chaos verifier (`python3 -m phoenix chaos`) are being built now.

## What it guarantees

At-least-once execution, effectively-once effects. A step may run more than once after a crash, but its side effect is applied once, because every attempt carries an idempotency key that the side-effect service deduplicates on, plus a fencing token that lets it refuse late writes from a worker whose lease was taken over. PHOENIX never claims "exactly once".

## How AI tools were used

To be filled in before submission.
