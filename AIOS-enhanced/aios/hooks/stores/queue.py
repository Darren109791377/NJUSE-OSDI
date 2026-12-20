from queue import Queue
from typing import List

REQUEST_QUEUE: dict[str, Queue] = {}

# Unique in-process sentinel used to wake blocking consumers on scheduler stop.
STOP_SENTINEL = object()


def getMessage(q: List):
    """Event-driven blocking get (no timeout polling).

    The original implementation used ``q.get(block=True, timeout=0.1)`` which
    made every scheduler thread wake up 10 times per second while idle.  Here
    the consumer blocks on the queue's own condition variable and is woken
    immediately by ``addMessage`` or by ``stopMessage`` (STOP_SENTINEL) during
    shutdown.
    """
    return q.get(block=True)


def addMessage(q: List, message: str):
    q.put(message)
    return None


def stopMessage(q: List):
    """Wake a thread blocked in ``getMessage`` with the stop sentinel."""
    q.put(STOP_SENTINEL)
    return None


def isEmpty(q: List):
    return q.empty()
