from contextlib import contextmanager

import pytest

from scripts import mongo_utils


class FakeTenants:
    """Minimal find_one supporting the filter/sort latest_read_replica uses."""

    def __init__(self, docs):
        self.docs = docs  # in insertion order; position stands in for _id order

    def find_one(self, flt, projection=None, sort=None):
        assert sort == [("_id", -1)]
        excluded = flt["rds_proxy_endpoint"]["$nin"]
        for doc in reversed(self.docs):
            if doc.get("rds_proxy_endpoint") not in excluded:
                return doc
        return None


def test_picks_latest_tenant_endpoint():
    tenants = FakeTenants([
        {"rds_proxy_endpoint": "old-replica"},
        {"rds_proxy_endpoint": "new-replica"},
    ])
    assert mongo_utils.latest_read_replica(tenants) == "new-replica"


def test_skips_tenants_without_endpoint():
    tenants = FakeTenants([{"rds_proxy_endpoint": "replica-a"}, {"rds_proxy_endpoint": ""}, {"rds_proxy_endpoint": None}])
    assert mongo_utils.latest_read_replica(tenants) == "replica-a"


def _patch_tenants(monkeypatch, docs):
    @contextmanager
    def fake_client(uri_env):
        yield object()
    monkeypatch.setattr(mongo_utils, "mongo_client", fake_client)
    monkeypatch.setattr(mongo_utils, "arch_db", lambda client: {"tenants": FakeTenants(docs)})


def test_resolve_prefers_latest_tenant_over_env(monkeypatch):
    _patch_tenants(monkeypatch, [{"rds_proxy_endpoint": "from-tenant"}])
    monkeypatch.setenv("READ_REPLICA", "from-env")
    assert mongo_utils.resolve_read_replica() == "from-tenant"


def test_resolve_falls_back_to_env_for_first_tenant(monkeypatch):
    _patch_tenants(monkeypatch, [])
    monkeypatch.setenv("READ_REPLICA", "from-env")
    assert mongo_utils.resolve_read_replica() == "from-env"


def test_resolve_fails_when_nothing_available(monkeypatch):
    _patch_tenants(monkeypatch, [])
    monkeypatch.delenv("READ_REPLICA", raising=False)
    with pytest.raises(RuntimeError):
        mongo_utils.resolve_read_replica()


def test_resolve_fails_without_arch_uri(monkeypatch):
    monkeypatch.delenv("ARCH_DB_URI", raising=False)
    with pytest.raises(RuntimeError):
        mongo_utils.resolve_read_replica()
