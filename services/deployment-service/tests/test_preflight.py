from services import orchestrator as orch
from tests.test_orchestrator import JOB, env  # noqa: F401  (fixture)


def test_existing_brand_fails_without_touching_anything(env):  # noqa: F811
    env.monkeypatch.setattr(orch.tenant_cleanup, "brand_exists", lambda brand_id, db: ["database ACME exists"])
    called = []
    env.monkeypatch.setattr(orch, "process_access_token", lambda data: called.append(1) or "tok")
    assert orch.run_pipeline(dict(JOB)) is False
    assert called == []
    assert env.executors.calls == []


def test_preflight_error_fails_closed(env):  # noqa: F811
    def boom(brand_id, db):
        raise RuntimeError("mysql unreachable")
    env.monkeypatch.setattr(orch.tenant_cleanup, "brand_exists", boom)
    assert orch.run_pipeline(dict(JOB)) is False
    assert env.executors.calls == []
