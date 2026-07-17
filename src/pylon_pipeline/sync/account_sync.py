"""Reverse-ETL: warehouse accounts -> Pylon accounts + custom fields.

Direct port of `pylon sync` from data-tools (data_tools/pylon.py) with the
same matching and update semantics — match by customer_id custom field, fall
back to primary domain; higher-priority warehouse rows (active, non-trial,
higher value) claim shared Pylon accounts first; conditional per-field update
rules; POST-then-PATCH on create because Pylon doesn't reliably set custom
fields on create. Adds --dry-run, which logs every intended write instead of
performing it.

This job is independent from `pylon ingest`: opposite direction, and it reads
the Postgres warehouse (dbt models), not ClickHouse.
"""

import logging

import psycopg2
import psycopg2.extras

log = logging.getLogger(__name__)

ACCOUNTS_QUERY = """
with ranked as (
    select
        row_number() over (
            partition by coalesce(email_domain::text, organization_id::text)
            order by is_active desc, annual_value desc nulls last, created_at
        ) as rn,
        *
    from dbt_models_census_models.census_accounts_information_for_zendesk_unified
    where plan not like '%dev%'
),
recent_opportunity_owner as (
    select
        account_id,
        owner_name
    from (
        select
            account_id,
            owner_name,
            row_number() over (
                partition by account_id
                order by close_date desc, created_date desc
            ) as rn
        from dbt_models_salesforce.salesforce_opportunity
        where record_type_name = 'Enterprise'
            and owner_name is not null
    ) ranked_opps
    where rn = 1
),
open_opportunity_type as (
    select
        account_id,
        type as opportunity_type
    from (
        select
            account_id,
            type,
            row_number() over (
                partition by account_id
                order by close_date asc nulls last, created_date desc
            ) as rn
        from dbt_models_salesforce.salesforce_opportunity
        where status = 'open'
            and record_type_name in ('Enterprise', 'Renewals')
            and type is not null
    ) ranked_open_opps
    where rn = 1
)
select
    r.*,
    oo.owner_name as account_executive,
    oot.opportunity_type as open_sfdc_opportunity_sales_type
from ranked r
left join dbt_models_salesforce.salesforce_account sa
    on sa.primary_email_domain = any(r.email_domain)
left join recent_opportunity_owner oo
    on sa.id = oo.account_id
left join open_opportunity_type oot
    on sa.id = oot.account_id
"""

# (Pylon custom field slug, warehouse column, can_update-after-initial-sync)
# can_update may be a callable(existing_value, account_row) for conditional rules.
CUSTOM_FIELD_MAP = [
    ("annual_value", "annual_value", True),
    ("created_at", "created_at", True),
    ("customer_id", "organization_id", True),
    ("data_warehouse", "primary_database",
     lambda existing, account: not existing or account["deployment"] == "cloud"),
    ("deployment", "deployment", True),
    ("domain_name", "dns_alias", True),
    ("email_domain", "email_domain", True),
    ("is_active", "is_active", True),
    ("account_executive", "account_executive", True),
    ("opportunity_type", "open_sfdc_opportunity_sales_type", True),
    ("last_known_version", "metabase_version",
     lambda existing, account: not existing or account["metabase_version_checked_at"]),
    ("last_known_version_date", "metabase_version_checked_at",
     lambda existing, account: not existing or account["metabase_version_checked_at"]),
    ("latest_user_count", "latest_user_count", True),
    ("name", "org_name_only", True),
    ("named_success_engineer", "named_success_engineer", True),
    ("plan", "plan", True),
    ("subscription_status", "subscription_status", True),
    ("support_tier", "support_tier", True),
    ("url", "harbormaster_link", True),
]

SKIP_DOMAINS = ("deleted.account", "deleted.user", "siglo.com.deleted")


def _fetch_warehouse_accounts(postgres_connect_string):
    conn = psycopg2.connect(postgres_connect_string)
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
            cursor.execute(ACCOUNTS_QUERY)
            return [dict(row) for row in cursor.fetchall()]
    finally:
        conn.close()


def _prepare(account):
    """Normalize a warehouse row into Pylon-compatible values (all strings)."""
    account["is_active"] = str(account["is_active"]).lower()
    account["annual_value"] = (
        str(int(account["annual_value"])) if account["annual_value"] is not None else None
    )
    account["latest_user_count"] = (
        str(int(account["latest_user_count"])) if account["latest_user_count"] is not None else None
    )
    account["created_at"] = account["created_at"].isoformat()
    # Date-only granularity to avoid churning Pylon on every version check
    account["metabase_version_checked_at"] = (
        account["metabase_version_checked_at"]
        and account["metabase_version_checked_at"].date().isoformat() + "T00:00:00Z"
    )
    account["org_name_only"] = account["organization_name"].split(" #")[0]

    raw_domains = account["email_domain"]
    if raw_domains:
        if isinstance(raw_domains, str) and raw_domains.startswith("{") and raw_domains.endswith("}"):
            domains = [d.strip() for d in raw_domains[1:-1].split(",") if d.strip()]
        elif isinstance(raw_domains, list):
            domains = raw_domains
        else:
            domains = []
    else:
        domains = []
    primary_domain = next(iter(domains), None)
    account["email_domain"] = primary_domain
    return account, domains, primary_domain


def run_sync(client, postgres_connect_string, dry_run=False):
    """Returns {"processed", "created", "updated", "skipped", "errors"}."""
    existing_accounts = client.fetch_all("accounts", label="pylon accounts")
    by_customer_id = {
        int(account["custom_fields"]["customer_id"]["value"]): account
        for account in existing_accounts
        if "customer_id" in account["custom_fields"]
    }
    by_domain = {
        account["primary_domain"]: account
        for account in existing_accounts
        if account["primary_domain"]
    }
    log.info("[sync] %d Pylon accounts fetched (%d with customer_id)",
             len(existing_accounts), len(by_customer_id))

    accounts = _fetch_warehouse_accounts(postgres_connect_string)
    log.info("[sync] %d warehouse account rows", len(accounts))

    # Active, non-trial, higher-value accounts first, so the best warehouse row
    # claims a shared Pylon account before a lower-priority duplicate can.
    accounts.sort(key=lambda a: (
        a["is_active"] is not True,
        a["subscription_status"] == "trial" if a.get("subscription_status") else False,
        a["annual_value"] is None,
        -(a["annual_value"] or 0),
    ))

    counts = {"processed": len(accounts), "created": 0, "updated": 0, "skipped": 0, "errors": 0}
    claimed_pylon_ids = set()
    would = "[dry-run] would have " if dry_run else ""

    for account in accounts:
        account, domains, primary_domain = _prepare(account)

        existing = None
        if account["organization_id"] in by_customer_id:
            existing = by_customer_id[account["organization_id"]]
        elif primary_domain in by_domain:
            # Pylon account created manually before signup; primary-domain-only
            # match keeps the logic simple (multi-domain without org id is unlikely)
            existing = by_domain[primary_domain]

        if existing:
            if existing["id"] in claimed_pylon_ids:
                counts["skipped"] += 1
                log.debug("[skip] Pylon account %s already claimed; ignoring customer_id=%s (domain=%s)",
                          existing["id"], account["organization_id"], primary_domain)
                continue
            claimed_pylon_ids.add(existing["id"])

            update_account = {}
            if existing["name"] != account["organization_name"]:
                update_account["name"] = account["organization_name"]

            existing_domains = existing["domains"] or []
            if primary_domain and (
                existing["primary_domain"] != primary_domain
                or primary_domain not in existing_domains
            ):
                update_account["domains"] = list(set(domains).union(existing_domains))
                update_account["primary_domain"] = primary_domain

            update_custom_fields = {}
            for pylon_field, account_field, can_update in CUSTOM_FIELD_MAP:
                existing_value = existing["custom_fields"].get(pylon_field, {}).get("value")
                if callable(can_update):
                    can_update = can_update(existing_value, account)
                # Pylon stores all custom values as strings; compare normalized
                if can_update and str(existing_value) != str(account[account_field]):
                    update_custom_fields[pylon_field] = account[account_field]
            if update_custom_fields:
                update_account["custom_fields"] = [
                    {"slug": field, "value": value}
                    for field, value in update_custom_fields.items()
                ]

            if update_account:
                try:
                    if not dry_run:
                        client.request_json("PATCH", f"accounts/{existing['id']}", update_account)
                    log.info("%supdated account %s (customer_id=%s): %s",
                             would, existing["id"], account["organization_id"], update_account)
                    counts["updated"] += 1
                except Exception as exc:
                    log.error("error updating account %s: %s", existing["id"], exc)
                    counts["errors"] += 1

        else:
            if primary_domain in SKIP_DOMAINS:
                counts["skipped"] += 1
                continue

            new_account = {
                "name": account["organization_name"],
                "primary_domain": primary_domain,
                "domains": domains,
                "custom_fields": [
                    {"slug": pylon_field, "value": account[account_field]}
                    for pylon_field, account_field, _ in CUSTOM_FIELD_MAP
                    # empty values cause internal server errors on create
                    if account[account_field]
                ],
            }
            try:
                if dry_run:
                    log.info("%screated account for customer_id=%s: %s",
                             would, account["organization_id"], new_account)
                else:
                    created = client.request_json("POST", "accounts", new_account)
                    new_id = created["data"]["id"]
                    # PATCH right after create: custom fields aren't reliably set on POST
                    client.request_json("PATCH", f"accounts/{new_id}", new_account)
                    log.info("created account %s for customer_id=%s", new_id, account["organization_id"])
                counts["created"] += 1
            except Exception as exc:
                log.error("error creating account for customer_id=%s: %s",
                          account["organization_id"], exc)
                counts["errors"] += 1

    log.info("[sync] processed %d accounts: %d created, %d updated, %d skipped, %d errors%s",
             counts["processed"], counts["created"], counts["updated"], counts["skipped"],
             counts["errors"], " (dry-run: nothing written)" if dry_run else "")
    return counts
