"""End-to-end pipeline tests against duckdb, driven through the real CLI."""

import duckdb
import pytest
from click.testing import CliRunner

from pylon_pipeline.cli import cli
from tests.conftest import DIRECTORY

WINDOW_ARGS = [
    "ingest", "--api-key", "test-key", "--destination", "duckdb",
    "--start", "2026-06-01", "--end", "2026-08-01",
]


def run_cli(args):
    result = CliRunner().invoke(cli, args, catch_exceptions=True)
    if result.exit_code != 0:
        raise AssertionError(f"CLI failed ({result.exit_code}):\n{result.output}") from result.exception
    return result


def db():
    return duckdb.connect("pylon.duckdb", read_only=True)


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr("pylon_pipeline.ingest.pacing.time.sleep", lambda seconds: None)


def test_window_ingest_loads_all_tables(pylon_api, isolated_dlt):
    result = run_cli(WINDOW_ARGS + ["--sample", "1"])

    with db() as con:
        assert con.sql("select count(*) from raw_pylon.issues").fetchone()[0] == 3
        assert con.sql("select count(*) from raw_pylon.issue_messages").fetchone()[0] == 4
        assert con.sql("select count(*) from raw_pylon.accounts").fetchone()[0] == 2
        assert con.sql("select count(*) from raw_pylon.users").fetchone()[0] == 1
        # promoted scalars + flat JSON columns landed
        row = con.sql(
            "select account_id, assignee_email, custom_fields, _deleted "
            "from raw_pylon.issues where id = 'iss_1'"
        ).fetchone()
        assert row[0] == "acc_for_iss_1"
        assert row[1] == "assignee@example.com"
        assert '"plan"' in row[2]
        assert row[3] is False
        # message text stripped from HTML without escaping artifacts
        text = con.sql(
            "select message_text from raw_pylon.issue_messages where id = 'msg_1a'"
        ).fetchone()[0]
        assert text == 'Hello "there"'

    assert "sample [issues] #1" in result.output
    assert "RUN SUMMARY" in result.output


def test_rerun_merges_instead_of_duplicating(pylon_api, isolated_dlt):
    run_cli(WINDOW_ARGS)
    run_cli(WINDOW_ARGS)

    with db() as con:
        assert con.sql("select count(*) from raw_pylon.issues").fetchone()[0] == 3
        dupes = con.sql(
            "select id from raw_pylon.issues group by id having count(*) > 1"
        ).fetchall()
        assert dupes == []
        assert con.sql("select count(*) from raw_pylon.issue_messages").fetchone()[0] == 4


def test_incremental_uses_and_advances_cursor(pylon_api, isolated_dlt):
    run_cli(["ingest", "--api-key", "test-key", "--destination", "duckdb",
             "--resources", "issues"])

    search_bodies = [r.json() for r in pylon_api.request_history if r.path == "/issues/search"]
    # first run: cursor is BACKFILL_START minus the 3600s lookback
    assert search_bodies[0]["filter"]["value"] == "2018-12-31T23:00:00Z"
    assert search_bodies[0]["filter"]["field"] == "updated_at"

    run_cli(["ingest", "--api-key", "test-key", "--destination", "duckdb",
             "--resources", "issues"])
    search_bodies = [r.json() for r in pylon_api.request_history if r.path == "/issues/search"]
    # second run: max updated_at seen (2026-07-04T10:00:00Z) minus 1h lookback
    assert search_bodies[-1]["filter"]["value"] == "2026-07-04T09:00:00Z"

    with db() as con:
        assert con.sql("select count(*) from raw_pylon.issues").fetchone()[0] == 3


def test_messages_watermark_skips_up_to_date_issues(pylon_api, isolated_dlt):
    run_cli(WINDOW_ARGS)
    message_requests_first = len(
        [r for r in pylon_api.request_history if r.path.endswith("/messages")]
    )
    assert message_requests_first == 3  # one per issue

    run_cli(WINDOW_ARGS)
    message_requests_total = len(
        [r for r in pylon_api.request_history if r.path.endswith("/messages")]
    )
    # nothing changed upstream -> watermark says every issue is up to date
    assert message_requests_total == message_requests_first


def test_mark_deleted_flags_vanished_directory_rows(pylon_api, isolated_dlt, monkeypatch):
    run_cli(WINDOW_ARGS)

    # acc_2 disappears from the API; next run with --mark-deleted must flag it
    monkeypatch.setitem(DIRECTORY, "accounts", DIRECTORY["accounts"][:1])
    run_cli(WINDOW_ARGS + ["--mark-deleted"])

    with db() as con:
        deleted = dict(con.sql("select id, _deleted from raw_pylon.accounts").fetchall())
        assert deleted == {"acc_1": False, "acc_2": True}


def test_incremental_run_never_soft_deletes_issues(pylon_api, isolated_dlt):
    run_cli(WINDOW_ARGS)
    # incremental only re-fetches recently-updated issues; --mark-deleted must
    # not tombstone the quiet ones
    run_cli(["ingest", "--api-key", "test-key", "--destination", "duckdb", "--mark-deleted"])

    with db() as con:
        flagged = con.sql("select count(*) from raw_pylon.issues where _deleted").fetchone()[0]
        assert flagged == 0
