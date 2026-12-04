import json

from services.rollback import RollbackLog, rollback_fields, run_rollback


class RecordingExecutors(dict):
    def __init__(self, fail=()):
        super().__init__()
        self.calls = []
        for name in ("drop_database", "delete_master_brand", "delete_tenant_doc",
                     "delete_pipelinecreds_doc", "remove_pagespeed_url"):
            self[name] = self._make(name, name in fail)

    def _make(self, name, should_fail):
        def run(action):
            self.calls.append(name)
            if should_fail:
                raise RuntimeError(f"{name} boom")
        return run


class FakeQueue:
    def __init__(self):
        self.fields = {}

    def save_rollback_actions(self, job_id, actions):
        self.fields["rollback_actions"] = json.dumps(actions)

    def get_rollback_actions(self, job_id):
        return json.loads(self.fields.get("rollback_actions", "[]"))

    def set_job_fields(self, job_id, fields):
        self.fields.update(fields)


ACTIONS = [
    {"action": "drop_database", "db": "ACME"},
    {"action": "delete_master_brand", "brand_id": "7", "db": "ACME"},
    {"action": "delete_tenant_doc", "brand_id": "7", "db": "ACME"},
    {"action": "delete_pipelinecreds_doc", "brand_id": "7", "db": "ACME"},
]


def test_runs_newest_first():
    ex = RecordingExecutors()
    ok, errors = run_rollback(ACTIONS, lambda m: None, ex)
    assert ok and errors == []
    assert ex.calls == ["delete_pipelinecreds_doc", "delete_tenant_doc", "delete_master_brand", "drop_database"]


def test_failure_does_not_stop_remaining_actions():
    ex = RecordingExecutors(fail={"delete_tenant_doc"})
    ok, errors = run_rollback(ACTIONS, lambda m: None, ex)
    assert not ok
    assert len(errors) == 1 and "delete_tenant_doc" in errors[0]
    assert ex.calls == ["delete_pipelinecreds_doc", "delete_tenant_doc", "delete_master_brand", "drop_database"]


def test_unknown_action_is_reported_not_raised():
    ok, errors = run_rollback([{"action": "nope"}], lambda m: None, RecordingExecutors())
    assert not ok and "unknown" in errors[0]


def test_log_persists_and_replays_after_restart():
    queue = FakeQueue()
    log = RollbackLog(queue, "job1")
    for a in ACTIONS:
        log.record(a)
    # a fresh worker only has what was persisted
    replayed = queue.get_rollback_actions("job1")
    assert replayed == ACTIONS
    ex = RecordingExecutors()
    ok, _ = run_rollback(replayed, lambda m: None, ex)
    assert ok and ex.calls[0] == "delete_pipelinecreds_doc"


def test_execute_writes_outcome_to_job():
    queue = FakeQueue()
    log = RollbackLog(queue, "job1")
    log.record(ACTIONS[0])
    log.execute(lambda m: None, RecordingExecutors(fail={"drop_database"}))
    assert queue.fields["rollback_status"] == "partial"
    assert "drop_database" in json.loads(queue.fields["rollback_errors"])[0]


def test_rollback_fields_statuses():
    assert rollback_fields([], True, [])["rollback_status"] == "none"
    assert rollback_fields(ACTIONS, True, [])["rollback_status"] == "completed"
    assert rollback_fields(ACTIONS, False, ["x"])["rollback_status"] == "partial"
