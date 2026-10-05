"""Cooperative deadlines for sandbox reads, separate from model generation."""
from contextlib import contextmanager
from contextvars import ContextVar
import time


_budget = ContextVar('file_read_budget', default=None)


@contextmanager
def read_budget(seconds, *, cancelled=None):
    parent = _budget.get()
    deadline = time.monotonic() + seconds if seconds is not None else float('inf')
    def stopped():
        return (time.monotonic() >= deadline or bool(cancelled and cancelled())
                or bool(parent and parent[0]()))
    def remaining():
        return min(deadline - time.monotonic(), parent[1]() if parent else float('inf'))
    token = _budget.set((stopped, remaining))
    try:
        yield
    finally:
        _budget.reset(token)


def stopped():
    budget = _budget.get()
    return bool(budget and budget[0]())


def check():
    if stopped():
        raise InterruptedError('File saving paused; saved source references remain available.')


def timeout(default):
    # Bound a blocked socket while the owner asks the worker to finish. Streamed
    # reads also check the deadline between chunks, including slow responses.
    check()
    budget = _budget.get()
    return max(.05, min(default, 15.0, budget[1]())) if budget else default
