"""Compensation log for onboarding jobs.

Each pipeline step records, *before* it runs, the undo actions for whatever it is
about to create. On failure the actions run in reverse order. Actions are plain
JSON-serialisable dicts so they can be persisted on the Redis job hash and replayed
by a fresh worker after a crash.

Safety rests on two invariants:
  * the pre-flight check guarantees none of these resources existed before the job,
  * every undo action is idempotent (DROP ... IF EXISTS, delete_many, ...).
"""

import json
from typing import Any, Callable, Dict, List, Optional, Tuple

from shared.utils.logger import get_logger

logger = get_logger("deployment-service.rollback")

Action = Dict[str, Any]
LogFn = Callable[[str], None]


def _default_executors() -> Dict[str, Callable[[Action], Any]]:
    # Imported lazily so this module (and its tests) don't need DB drivers.
    from scripts import tenant_cleanup as tc

    return {
        "drop_database": lambda a: tc.drop_database(a["db"]),
        "delete_master_brand": lambda a: tc.delete_master_brand(a["brand_id"], a["db"]),
        "remove_pagespeed_url": lambda a: tc.remove_pagespeed_url(
            a["brand_name"], a["url"], a["doc_existed"], a["url_existed"]
        ),
        "delete_tenant_doc": lambda a: tc.delete_tenant_docs(a["brand_id"], a["db"], strict=True),
        "delete_pipelinecreds_doc": lambda a: tc.delete_pipelinecreds_docs(a["brand_id"], a["db"], strict=True),
    }


def _describe(action: Action) -> str:
    details = ", ".join(f"{k}={v}" for k, v in action.items() if k != "action")
    return f"{action.get('action')}({details})"


def run_rollback(
    actions: List[Action],
    log_fn: Optional[LogFn] = None,
    executors: Optional[Dict[str, Callable[[Action], Any]]] = None,
) -> Tuple[bool, List[str]]:
    """Run actions newest-first. Each runs independently; returns (all_ok, errors)."""
    log = log_fn or logger.info
    table = executors if executors is not None else _default_executors()
    errors: List[str] = []

    for action in reversed(actions):
        desc = _describe(action)
        fn = table.get(action.get("action"))
        if fn is None:
            errors.append(f"{desc}: unknown rollback action")
            log(f"Rollback: unknown action {desc}")
            continue
        try:
            fn(action)
            log(f"Rollback: {desc} done")
        except Exception as exc:
            errors.append(f"{desc}: {exc}")
            log(f"Rollback: {desc} FAILED: {exc}")
    return not errors, errors


def rollback_fields(actions: List[Action], ok: bool, errors: List[str]) -> Dict[str, str]:
    """Fields written to the Redis job hash describing the rollback outcome."""
    if not actions:
        status = "none"
    else:
        status = "completed" if ok else "partial"
    return {"rollback_status": status, "rollback_errors": json.dumps(errors)}


class RollbackLog:
    """Ordered undo actions for one job, mirrored to Redis when a queue is given."""

    def __init__(self, queue=None, job_id: str = ""):
        self.queue = queue
        self.job_id = job_id
        self.actions: List[Action] = []

    def record(self, action: Action) -> None:
        self.actions.append(dict(action))
        if self.queue is not None and self.job_id:
            self.queue.save_rollback_actions(self.job_id, self.actions)

    def execute(
        self,
        log_fn: Optional[LogFn] = None,
        executors: Optional[Dict[str, Callable[[Action], Any]]] = None,
    ) -> Tuple[bool, List[str]]:
        ok, errors = run_rollback(self.actions, log_fn, executors)
        if self.queue is not None and self.job_id:
            self.queue.set_job_fields(self.job_id, rollback_fields(self.actions, ok, errors))
        return ok, errors
