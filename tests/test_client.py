from pylon_pipeline.ingest.pacing import EndpointPacer


def test_paginate_get_follows_cursor_until_has_next_page_false(client):
    pages = list(client.paginate_get(
        "issues",
        {"start_time": "2026-06-01T00:00:00Z", "end_time": "2026-07-01T00:00:00Z", "limit": 20000},
        family="issues_list",
    ))
    # 2 matching issues at page_size=2 -> one page; envelope reports has_next_page False
    records = [record for page in pages for record in page]
    assert [r["id"] for r in records] == ["iss_1", "iss_2"]


def test_paginate_get_pages_through_multiple_pages(client):
    pages = list(client.paginate_get(
        "issues",
        {"start_time": "2026-06-01T00:00:00Z", "end_time": "2026-08-01T00:00:00Z", "limit": 20000},
        family="issues_list",
    ))
    records = [record for page in pages for record in page]
    # 3 matches at page_size=2 -> two pages, second requested with cursor=2
    assert [r["id"] for r in records] == ["iss_1", "iss_2", "iss_3"]


def test_paginate_search_sends_cursor_in_body(client, pylon_api):
    body = {"filter": {"field": "updated_at", "operator": "time_is_after",
                       "value": "2026-01-01T00:00:00Z"}, "limit": 500}
    pages = list(client.paginate_search(body))
    records = [record for page in pages for record in page]
    assert [r["id"] for r in records] == ["iss_1", "iss_2", "iss_3"]
    search_requests = [r for r in pylon_api.request_history if r.path == "/issues/search"]
    assert len(search_requests) == 2
    assert search_requests[1].json()["cursor"] == "2"


def test_messages_without_pagination_key_returns_single_batch(client):
    messages = client.get_issue_messages("iss_1")
    assert [m["id"] for m in messages] == ["msg_1a", "msg_1b"]


def test_messages_404_is_skipped_not_raised(client):
    assert client.get_issue_messages("iss_gone") is None


def test_pacer_counts_and_spaces_requests(client, fast_pacer):
    list(client.paginate_get(
        "issues",
        {"start_time": "2026-06-01T00:00:00Z", "end_time": "2026-08-01T00:00:00Z", "limit": 20000},
        family="issues_list",
    ))
    assert fast_pacer.requests_made["issues_list"] == 2  # two pages -> two paced requests


def test_pacer_sleeps_only_the_remaining_interval():
    sleeps = []
    fake_now = {"t": 0.0}

    def clock():
        return fake_now["t"]

    def sleeper(seconds):
        sleeps.append(seconds)
        fake_now["t"] += seconds

    pacer = EndpointPacer({"issues_list": 10}, sleeper=sleeper, clock=clock)  # 6s interval
    pacer.wait("issues_list")          # first request: no sleep
    fake_now["t"] += 2.0               # 2s of work
    pacer.wait("issues_list")          # should sleep the remaining 4s
    assert sleeps == [4.0]
