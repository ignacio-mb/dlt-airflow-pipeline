from datetime import datetime

import pytest

from pylon_pipeline.ingest.client import PylonClient
from pylon_pipeline.sync import account_sync
from pylon_pipeline.sync.account_sync import run_sync

API = "https://api.usepylon.com"

PYLON_ACCOUNTS = [
    {
        "id": "pyl_1",
        "name": "Acme",
        "primary_domain": "acme.com",
        "domains": ["acme.com"],
        "custom_fields": {
            "customer_id": {"slug": "customer_id", "value": "101"},
            "plan": {"slug": "plan", "value": "pro"},
        },
    },
]


def warehouse_row(**overrides):
    row = {
        "organization_id": 101,
        "organization_name": "Acme",
        "is_active": True,
        "subscription_status": "active",
        "annual_value": 50000,
        "created_at": datetime(2024, 1, 1, 12, 0, 0),
        "metabase_version_checked_at": None,
        "email_domain": "{acme.com}",
        "deployment": "cloud",
        "primary_database": "postgres",
        "dns_alias": "acme",
        "account_executive": "AE One",
        "open_sfdc_opportunity_sales_type": "New Business",
        "metabase_version": "v1.55",
        "latest_user_count": 25,
        "named_success_engineer": None,
        "plan": "enterprise",
        "support_tier": "gold",
        "harbormaster_link": "https://hm/acme",
    }
    row.update(overrides)
    return row


@pytest.fixture
def sync_api(requests_mock):
    requests_mock.get(f"{API}/accounts", json={"data": PYLON_ACCOUNTS})
    requests_mock.patch(f"{API}/accounts/pyl_1", json={"data": {"id": "pyl_1"}})
    requests_mock.post(f"{API}/accounts", json={"data": {"id": "pyl_new"}})
    requests_mock.patch(f"{API}/accounts/pyl_new", json={"data": {"id": "pyl_new"}})
    return requests_mock


@pytest.fixture
def client(sync_api, fast_pacer):
    return PylonClient("test-key", pacer=fast_pacer)


def test_dry_run_decides_but_never_writes(sync_api, client, monkeypatch):
    monkeypatch.setattr(account_sync, "_fetch_warehouse_accounts", lambda dsn: [
        warehouse_row(),                                        # matches pyl_1 -> update (plan changed)
        warehouse_row(organization_id=202, organization_name="Globex",
                      email_domain="{globex.com}"),             # no match -> create
    ])
    counts = run_sync(client, "postgresql://unused", dry_run=True)

    assert counts == {"processed": 2, "created": 1, "updated": 1, "skipped": 0, "errors": 0}
    writes = [r for r in sync_api.request_history if r.method in ("POST", "PATCH")]
    assert writes == []


def test_update_patches_only_changed_fields(sync_api, client, monkeypatch):
    monkeypatch.setattr(account_sync, "_fetch_warehouse_accounts",
                        lambda dsn: [warehouse_row()])
    counts = run_sync(client, "postgresql://unused")

    assert counts["updated"] == 1 and counts["errors"] == 0
    patches = [r for r in sync_api.request_history if r.method == "PATCH"]
    assert len(patches) == 1
    sent = patches[0].json()
    changed_slugs = {field["slug"] for field in sent["custom_fields"]}
    assert "plan" in changed_slugs           # pro -> enterprise
    assert "customer_id" not in changed_slugs  # unchanged -> not resent


def test_create_posts_then_patches_for_custom_fields(sync_api, client, monkeypatch):
    monkeypatch.setattr(account_sync, "_fetch_warehouse_accounts", lambda dsn: [
        warehouse_row(organization_id=202, organization_name="Globex",
                      email_domain="{globex.com}"),
    ])
    counts = run_sync(client, "postgresql://unused")

    assert counts["created"] == 1 and counts["errors"] == 0
    methods = [(r.method, r.path) for r in sync_api.request_history if r.method != "GET"]
    assert methods == [("POST", "/accounts"), ("PATCH", "/accounts/pyl_new")]


def test_duplicate_rows_claim_pylon_account_once(sync_api, client, monkeypatch):
    monkeypatch.setattr(account_sync, "_fetch_warehouse_accounts", lambda dsn: [
        warehouse_row(),                                # active row claims pyl_1
        warehouse_row(is_active=False, annual_value=None),  # duplicate -> skipped
    ])
    counts = run_sync(client, "postgresql://unused")

    assert counts["updated"] == 1
    assert counts["skipped"] == 1
