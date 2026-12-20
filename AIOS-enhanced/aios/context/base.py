# This file contains the context manager base implementation.
# It is subclassed in the simple_context.py file for the SimpleContextManager.

import json
import os
import time


class BaseContextManager:
    """Context manager base with persistent snapshot/recover support.

    [enhanced] ``gen_snapshot`` / ``gen_recover`` were empty stubs in stock
    AIOS. They now persist a JSON snapshot per ``pid`` under
    ``aios/context/context_restoration/`` (atomic tmp + rename) and recover it
    back, giving a minimal crash-recovery primitive for context state.
    """

    def __init__(self):
        self.context_dir = os.path.join(os.getcwd(), "aios", "context", "context_restoration")
        if not os.path.exists(self.context_dir):
            os.makedirs(self.context_dir)

    def _snapshot_path(self, pid) -> str:
        return os.path.join(self.context_dir, f"{pid}.json")

    def start(self):
        pass

    def gen_snapshot(self, pid, context):
        """Persist ``context`` for ``pid`` to disk atomically. Returns the path."""
        path = self._snapshot_path(pid)
        tmp = path + ".tmp"
        payload = {"pid": pid, "context": context, "timestamp": time.time()}
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, default=str)
        os.replace(tmp, path)
        return path

    def gen_recover(self, pid):
        """Load the latest persisted snapshot for ``pid``; None if absent/corrupt."""
        path = self._snapshot_path(pid)
        if not os.path.exists(path):
            return None
        try:
            with open(path, "r", encoding="utf-8") as fh:
                payload = json.load(fh)
            return payload.get("context")
        except Exception:
            return None

    def stop(self):
        pass
