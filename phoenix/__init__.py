"""PHOENIX: a small durable workflow engine with a chaos verifier.

Workflows are lists of named steps. Each finished step is saved, so after a
crash the work resumes at the first unfinished step. A chaos verifier kills
workers and the coordinator at random and then checks that every workflow
finished and every side effect was applied once.

Guarantee, stated plainly: at-least-once execution, effectively-once effects
(through idempotency keys and fencing tokens). Never "exactly once".
"""

__version__ = "0.1.0"

# Oldest Python we support. Kept here so the CLI and tests share one value.
MIN_PYTHON = (3, 10)
