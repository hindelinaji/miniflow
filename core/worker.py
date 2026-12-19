"""Single-machine worker compatibility helpers."""
import threading


class WorkerRegistry:
    def __init__(self):
        self._lock = threading.RLock()
        self._workers = {}

    def heartbeat(self, worker_id):
        with self._lock:
            self._workers[worker_id] = {"status": "idle"}

    def snapshot(self):
        with self._lock:
            return dict(self._workers)
