"""Shared execution-context helpers for Batch and Streaming tasks."""
from dataclasses import dataclass
from typing import Callable, Any


@dataclass
class ExecutionContext:
    run_id: int
    pipeline: str
    task: str
    params: dict
    log: Callable[[str, str], Any]
    cancel: Any = None
    xcom: dict = None

    def as_dict(self):
        return {
            "run_id": self.run_id,
            "pipeline": self.pipeline,
            "task": self.task,
            "params": self.params,
            "log": self.log,
            "cancel": self.cancel,
            "xcom": dict(self.xcom or {}),
        }
