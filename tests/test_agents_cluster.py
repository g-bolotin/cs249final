import os
import time
import uuid
import httpx
import pytest

DEFAULT_NODES = "http://localhost:8001,http://localhost:8002,http://localhost:8003"
NODES = [u.strip().rstrip("/") for u in os.getenv("CLUSTER_NODES", DEFAULT_NODES).split(",") if u.strip()]

TINY_PNG = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
    b"\x08\x06\x00\x00\x00\x1f\x15\xc4\x89\x00\x00\x00\nIDATx\x9cc\x00\x01"
    b"\x00\x00\x05\x00\x01\r\n-\xb4\x00\x00\x00\x00IEND\xaeB`\x82"
)


def get_auth_headers(client: httpx.Client, base_url: str, username: str, password: str = "testpass123") -> dict[str, str]:
    """Registers (if needed) and logs in on the target node, returning Bearer auth headers."""
    client.post(f"{base_url}/register", json={"username": username, "password": password})
    res = client.post(f"{base_url}/token", data={"username": username, "password": password})
    assert res.status_code == 200, f"Login failed on {base_url} for {username}: {res.text}"
    return {"Authorization": f"Bearer {res.json()['access_token']}"}


@pytest.fixture(scope="module")
def client():
    with httpx.Client(timeout=10.0) as c:
        for url in NODES[:2]:
            res = c.get(f"{url}/health")
            assert res.status_code == 200, f"Node unreachable: {url}"
        yield c


def test_agent_whitelist_rejects_unregistered_class(client):
    res = client.post(
        f"{NODES[0]}/agent",
        json={
            "agent_class": "MaliciousAgent",
            "origin_node": "attacker",
            "itinerary": [],
            "state": {},
        },
    )
    assert res.status_code == 400
    assert "Unregistered" in res.json()["detail"]


def test_query_agent_aggregates_across_nodes(client):
    run_id = uuid.uuid4().hex[:8]
    shared_tag = f"agenttest_{run_id}"
    artist_a = f"artist_a_{run_id}"
    artist_b = f"artist_b_{run_id}"

    headers_a = get_auth_headers(client, NODES[0], artist_a)
    headers_b = get_auth_headers(client, NODES[1], artist_b)

    r1 = client.post(
        f"{NODES[0]}/publish",
        headers=headers_a,
        data={"artist": artist_a, "title": f"Work One {run_id}", "tags": shared_tag},
        files={"image": ("one.png", TINY_PNG, "image/png")},
    )
    assert r1.status_code == 200
    art1_id = r1.json()["artwork_id"]

    r2 = client.post(
        f"{NODES[1]}/publish",
        headers=headers_b,
        data={"artist": artist_b, "title": f"Work Two {run_id}", "tags": shared_tag},
        files={"image": ("two.png", TINY_PNG, "image/png")},
    )
    assert r2.status_code == 200
    art2_id = r2.json()["artwork_id"]

    q_res = client.get(f"{NODES[0]}/agent/query", params={"q": shared_tag})
    assert q_res.status_code == 200
    data = q_res.json()

    assert data["status"] == "completed"
    assert len(data["visited"]) >= 2, f"Expected agent to visit >=2 nodes, visited: {data['visited']}"

    returned_ids = {a["artwork_id"] for a in data["artworks"]}
    assert art1_id in returned_ids
    assert art2_id in returned_ids


def test_query_agent_skips_unreachable_node(client):
    peers = client.get(f"{NODES[0]}/health").json().get("peers", [])
    assert peers, "Node 1 has no SEED_PEERS configured"
    valid_peer = peers[0] if peers[0].startswith("http") else f"http://{peers[0]}"

    dead_url = "http://127.0.0.1:59999"
    res = client.post(
        f"{NODES[0]}/agent",
        json={
            "agent_class": "QueryAgent",
            "origin_node": "test-origin",
            "itinerary": [dead_url, valid_peer],
            "state": {"q": "nonexistent_tag_xyz"},
        },
    )
    assert res.status_code == 200
    data = res.json()

    assert data["status"] == "completed"
    assert len(data["visited"]) == 2
    skipped_urls = [s["url"] for s in data["state"].get("skipped_nodes", [])]
    assert dead_url in skipped_urls


def test_notification_dispatch_normal_flow(client):
    run_id = uuid.uuid4().hex[:8]
    artist = f"dispatch_artist_{run_id}"
    sub1, sub2 = f"sub1_{run_id}", f"sub2_{run_id}"

    artist_headers = get_auth_headers(client, NODES[0], artist)
    sub_headers = {
        sub1: get_auth_headers(client, NODES[0], sub1),
        sub2: get_auth_headers(client, NODES[0], sub2),
    }

    for sub in (sub1, sub2):
        r = client.post(
            f"{NODES[0]}/subscribe",
            headers=sub_headers[sub],
            json={"subscriber_id": sub, "target_type": "artist", "target_value": artist, "action": "follow"},
        )
        assert r.status_code == 200

    pub = client.post(
        f"{NODES[0]}/publish",
        headers=artist_headers,
        data={"artist": artist, "title": f"Dispatch Piece {run_id}", "tags": "dispatch"},
        files={"image": ("art.png", TINY_PNG, "image/png")},
    )
    assert pub.status_code == 200
    art_id = pub.json()["artwork_id"]

    disp = client.post(f"{NODES[0]}/agent/dispatch")
    assert disp.status_code == 200
    assert disp.json()["status"] == "completed"
    assert f"{sub1}:{art_id}" in disp.json()["dispatched_ids"]
    assert f"{sub2}:{art_id}" in disp.json()["dispatched_ids"]

    for sub in (sub1, sub2):
        inbox = client.get(f"{NODES[0]}/notifications/{sub}", headers=sub_headers[sub]).json()["notifications"]
        matching = [n for n in inbox if n["artwork_id"] == art_id]
        assert len(matching) == 1
        assert matching[0]["status"] == "sent"


def test_notification_dispatch_crash_recovery(client):
    run_id = uuid.uuid4().hex[:8]
    agent_id = f"crash-agent-{run_id}"
    art_id = f"art-{run_id}"
    now = time.time()

    batch = [
        {
            "id": f"u{i}_{run_id}:{art_id}",
            "subscriber_id": f"u{i}_{run_id}",
            "artwork_id": art_id,
            "artist": "tatsuki",
            "title": "Crash Test",
            "created_at": now,
        }
        for i in range(1, 5)
    ]

    stale_checkpoint = {
        "agent_id": agent_id,
        "agent_class": "NotificationDispatchAgent",
        "origin_node": "node-1",
        "owner_node": "crashed-node-1",
        "itinerary": [],
        "status": "running",
        "updated_at": now - 30.0,
        "state": {
            "batch": batch,
            "dispatched_ids": [batch[0]["id"], batch[1]["id"]],
            "peer_urls": [],
            "delay_per_item": 0.0,
        },
    }

    ckpt_res = client.post(f"{NODES[1]}/agent/checkpoint", json=stale_checkpoint)
    assert ckpt_res.status_code == 200

    rec_res = client.post(f"{NODES[1]}/agent/recover", params={"stale_seconds": 5.0})
    assert rec_res.status_code == 200
    recovered = [a for a in rec_res.json()["recovered_agents"] if a["agent_id"] == agent_id]
    assert len(recovered) == 1
    assert recovered[0]["status"] == "completed"
    assert recovered[0]["previous_owner"] == "crashed-node-1"
    assert recovered[0]["total_dispatched"] == 4

    # Verify items #3 and #4 were delivered on Node 2
    for item in batch[2:]:
        headers = get_auth_headers(client, NODES[1], item["subscriber_id"])
        inbox = client.get(f"{NODES[1]}/notifications/{item['subscriber_id']}", headers=headers).json()["notifications"]
        assert any(n["id"] == item["id"] and n["status"] == "sent" for n in inbox)

    # Verify items #1 and #2 were NOT duplicated on Node 2
    for item in batch[:2]:
        headers = get_auth_headers(client, NODES[1], item["subscriber_id"])
        inbox = client.get(f"{NODES[1]}/notifications/{item['subscriber_id']}", headers=headers).json()["notifications"]
        assert not any(n["id"] == item["id"] for n in inbox)

    rec_again = client.post(f"{NODES[1]}/agent/recover", params={"stale_seconds": 5.0})
    assert not any(a["agent_id"] == agent_id for a in rec_again.json()["recovered_agents"])