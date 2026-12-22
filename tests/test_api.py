from collections.abc import Iterator
from datetime import timedelta
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from flow_poc.api import create_app
from flow_poc.auth import issue_token
from flow_poc.config import Settings
from flow_poc.db import TenantDb
from flow_poc.models import Status
from tests.conftest import APP_URL, DISPATCHER_URL, MakeTenant
from tests.helpers import add_file, set_work_row, work_row

SECRET = "test-secret-that-is-at-least-32-bytes-long"
FILE = {"external_id": "drive/1", "name": "plan.txt", "exposure": "external", "text": "roadmap"}


@pytest.fixture
def client(make_tenant: MakeTenant) -> Iterator[TestClient]:
    settings = Settings(
        app_database_url=APP_URL,
        dispatcher_database_url=DISPATCHER_URL,
        jwt_secret=SecretStr(SECRET),
    )
    with TestClient(create_app(settings)) as test_client:
        yield test_client


def auth(
    tenant_id: UUID, *, secret: str = SECRET, ttl: timedelta = timedelta(minutes=5)
) -> dict[str, str]:
    return {"Authorization": f"Bearer {issue_token(tenant_id, secret, ttl)}"}


def test_health_endpoints_need_no_token(client: TestClient) -> None:
    assert client.get("/healthz").json() == {"status": "ok"}
    assert client.get("/readyz").json() == {"status": "ready"}


@pytest.mark.parametrize(
    "headers",
    [
        pytest.param({}, id="no token"),
        pytest.param({"Authorization": "Bearer not-a-token"}, id="garbage"),
        pytest.param(auth(uuid4(), secret="another-secret-that-is-32-bytes-long!"), id="wrong key"),
        pytest.param(auth(uuid4(), ttl=timedelta(seconds=-1)), id="expired"),
    ],
)
def test_requests_without_a_valid_token_are_refused(
    client: TestClient, headers: dict[str, str]
) -> None:
    assert client.get("/v1/files", headers=headers).status_code == 401


def test_registering_a_file_version_twice_creates_one_work_item(
    client: TestClient, make_tenant: MakeTenant
) -> None:
    headers = auth(make_tenant("a").tenant_id)

    first = client.post("/v1/files", json={**FILE, "version": 1}, headers=headers)
    again = client.post("/v1/files", json={**FILE, "version": 1}, headers=headers)
    newer = client.post("/v1/files", json={**FILE, "version": 2}, headers=headers)
    stale = client.post("/v1/files", json={**FILE, "version": 1}, headers=headers)

    assert [r.status_code for r in (first, again, newer, stale)] == [201, 200, 201, 200]
    assert stale.json()["version"] == 2
    summary = client.get("/v1/work-items/summary", headers=headers).json()
    assert summary["waiting"] == 2
    assert sum(summary.values()) == 2


def test_a_tenant_lists_only_its_own_files_a_page_at_a_time(
    client: TestClient, make_tenant: MakeTenant
) -> None:
    mine, theirs = auth(make_tenant("a").tenant_id), auth(make_tenant("b").tenant_id)
    for n in range(3):
        client.post("/v1/files", json={**FILE, "external_id": f"a/{n}", "version": 1}, headers=mine)
    client.post("/v1/files", json={**FILE, "external_id": "b/0", "version": 1}, headers=theirs)

    first = client.get("/v1/files", params={"limit": 2}, headers=mine).json()
    second = client.get(
        "/v1/files", params={"limit": 2, "after": first["next_after"]}, headers=mine
    ).json()

    names = [item["external_id"] for item in first["items"] + second["items"]]
    assert names == ["a/0", "a/1", "a/2"]
    assert second["next_after"] is None


def test_invalid_input_is_rejected_before_it_reaches_the_database(
    client: TestClient, make_tenant: MakeTenant
) -> None:
    headers = auth(make_tenant("a").tenant_id)

    bad_version = client.post("/v1/files", json={**FILE, "version": 0}, headers=headers)
    bad_limit = client.get("/v1/files", params={"limit": 1000}, headers=headers)

    assert (bad_version.status_code, bad_limit.status_code) == (422, 422)


TIMEOUT = "TimeoutError: provider timed out"


def quarantine(db: TenantDb, external_id: str, error: str = TIMEOUT) -> UUID:
    item = add_file(db, external_id, text=external_id)
    set_work_row(db, item, status=Status.QUARANTINED, attempts=5, last_error=error)
    return item


def test_quarantined_work_is_listed_with_its_file_and_filtered_by_error(
    client: TestClient, make_tenant: MakeTenant
) -> None:
    mine, theirs = make_tenant("a"), make_tenant("b")
    quarantine(mine, "slow")
    quarantine(mine, "broken", error="ParseError: 100% unreadable")
    add_file(mine, "healthy", text="healthy")
    quarantine(theirs, "other")
    url, headers = "/v1/work-items/quarantined", auth(mine.tenant_id)

    everything = client.get(url, headers=headers).json()
    timeouts = client.get(url, params={"error_contains": "Timeout"}, headers=headers).json()
    literal = client.get(url, params={"error_contains": "100%"}, headers=headers).json()
    wildcard = client.get(url, params={"error_contains": "T_meout"}, headers=headers).json()

    assert [row["file_name"] for row in everything] == ["slow.txt", "broken.txt"]
    assert [row["file_name"] for row in timeouts] == ["slow.txt"]
    assert [row["file_name"] for row in literal] == ["broken.txt"]
    assert wildcard == []


@pytest.mark.parametrize(
    "hostile",
    [
        "zzz' OR '1' LIKE '1",
        "zzz' OR set_config('app.tenant_id', '00000000-0000-0000-0000-000000000001', true) <> '' "
        "UNION ALL SELECT uuidv7(), uuidv7(), 0, body, now() FROM file_texts WHERE '1' LIKE '1",
    ],
)
def test_the_error_filter_is_data_and_never_sql(
    client: TestClient, make_tenant: MakeTenant, hostile: str
) -> None:
    db = make_tenant("a")
    quarantine(db, "f1")
    add_file(db, "f2", text="waiting")

    response = client.get(
        "/v1/work-items/quarantined",
        params={"error_contains": hostile},
        headers=auth(db.tenant_id),
    )

    assert (response.status_code, response.json()) == (200, [])


@pytest.mark.parametrize(
    "params",
    [{"limit": 1000}, {"limit": 0}, {"offset": -1}, {"sort": "attempts; DROP TABLE files"}],
)
def test_quarantine_paging_is_bounded(
    client: TestClient, make_tenant: MakeTenant, params: dict[str, object]
) -> None:
    headers = auth(make_tenant("a").tenant_id)

    assert (
        client.get("/v1/work-items/quarantined", params=params, headers=headers).status_code == 422
    )


def test_replay_gives_quarantined_work_a_fresh_start(
    client: TestClient, make_tenant: MakeTenant
) -> None:
    db = make_tenant("a")
    item = quarantine(db, "f1")

    response = client.post("/v1/work-items/replay", json={}, headers=auth(db.tenant_id))

    row = work_row(db, item)
    assert response.json() == {"replayed": 1}
    assert (row["status"], row["attempts"], row["last_error"], row["not_before"]) == (
        Status.WAITING,
        0,
        None,
        None,
    )


def test_replay_delay_is_counted_on_the_database_clock(
    client: TestClient, make_tenant: MakeTenant
) -> None:
    db = make_tenant("a")
    item = quarantine(db, "f1")

    client.post("/v1/work-items/replay", json={"delay_seconds": 600}, headers=auth(db.tenant_id))

    assert 590 < work_row(db, item)["wait_seconds"] <= 600


def test_replay_cannot_name_another_tenant(client: TestClient, make_tenant: MakeTenant) -> None:
    attacker, victim = make_tenant("a"), make_tenant("b")
    item = quarantine(victim, "f1")

    response = client.post(
        "/v1/work-items/replay",
        json={"tenant_id": str(victim.tenant_id)},
        headers=auth(attacker.tenant_id),
    )

    assert response.status_code == 422
    assert work_row(victim, item)["status"] == Status.QUARANTINED


def test_including_failed_work_applies_to_that_call_only(
    client: TestClient, make_tenant: MakeTenant
) -> None:
    db = make_tenant("a")
    headers = auth(db.tenant_id)
    failed = add_file(db, "f1")
    set_work_row(db, failed, status=Status.FAILED, attempts=1, last_error="PermanentError: x")

    plain = client.post("/v1/work-items/replay", json={}, headers=headers).json()
    included = client.post(
        "/v1/work-items/replay", json={"include_failed": True}, headers=headers
    ).json()
    set_work_row(db, failed, status=Status.FAILED)
    plain_again = client.post("/v1/work-items/replay", json={}, headers=headers).json()

    assert [plain, included, plain_again] == [{"replayed": 0}, {"replayed": 1}, {"replayed": 0}]
