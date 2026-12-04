import os
import time
import uuid
import httpx
import pytest

# Default to local Docker Compose; override with Tailscale URLs for Proxmox VMs:
# CLUSTER_NODES="http://art-node-1.tailXXXXX.ts.net:8000,http://art-node-2.tailXXXXX.ts.net:8000,http://art-node-3.tailXXXXX.ts.net:8000"
DEFAULT_NODES = "http://localhost:8001,http://localhost:8002,http://localhost:8003"
NODES = [u.strip().rstrip("/") for u in os.getenv("CLUSTER_NODES", DEFAULT_NODES).split(",") if u.strip()]

# Tiny valid 1x1 PNG bytes for test uploads
TINY_PNG = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
    b"\x08\x06\x00\x00\x00\x1f\x15\xc4\x89\x00\x00\x00\nIDATx\x9cc\x00\x01"
    b"\x00\x00\x05\x00\x01\r\n-\xb4\x00\x00\x00\x00IEND\xaeB`\x82"
)


@pytest.fixture(scope="module")
def client():
    with httpx.Client(timeout=10.0) as c:
        # Verify at least 2 nodes are reachable before running cluster tests
        for url in NODES[:2]:
            res = c.get(f"{url}/health")
            assert res.status_code == 200, f"Node unreachable: {url}"
        # log in once; the token works on every node
        tokens = {}
        for url in NODES:
            try:
                c.post(f"{url}/register", json={"username": "cluster-test", "password": "cluster-test-pw"})
                tok = c.post(f"{url}/token", data={"username": "cluster-test", "password": "cluster-test-pw"})
                if tok.status_code == 200:
                    tokens[httpx.URL(url).netloc] = tok.json()["access_token"]
            except httpx.RequestError:
                pass  # that node is down; requests to it go without a token

        def add_token(request):
            token = tokens.get(request.url.netloc)
            if token:
                request.headers["Authorization"] = f"Bearer {token}"

        c.event_hooks = {"request": [add_token]}
        yield c
        
    


def test_agent_whitelist_rejects_unregistered_class(client):
    """Security check: AGENT_REGISTRY must reject unknown agent classes."""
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
    """
    Publishes distinct artworks on Node 1 and Node 2 with a shared unique tag,
    then launches QueryAgent from Node 1 and verifies it visits multiple nodes
    and returns both artworks.
    """
    run_id = uuid.uuid4().hex[:8]
    shared_tag = f"agenttest_{run_id}"

    # Publish on Node 1
    r1 = client.post(
        f"{NODES[0]}/publish",
        data={"artist": f"artist_a_{run_id}", "title": f"Work One {run_id}", "tags": shared_tag},
        files={"image": ("one.png", TINY_PNG, "image/png")},
    )
    assert r1.status_code == 200
    art1_id = r1.json()["artwork_id"]

    # Publish on Node 2
    r2 = client.post(
        f"{NODES[1]}/publish",
        data={"artist": f"artist_b_{run_id}", "title": f"Work Two {run_id}", "tags": shared_tag},
        files={"image": ("two.png", TINY_PNG, "image/png")},
    )
    assert r2.status_code == 200
    art2_id = r2.json()["artwork_id"]

    # Launch QueryAgent from Node 1
    q_res = client.get(f"{NODES[0]}/agent/query", params={"q": shared_tag})
    assert q_res.status_code == 200
    data = q_res.json()

    assert data["status"] == "completed"
    assert len(data["visited"]) >= 2, f"Expected agent to visit >=2 nodes, visited: {data['visited']}"

    returned_ids = {a["artwork_id"] for a in data["artworks"]}
    assert art1_id in returned_ids
    assert art2_id in returned_ids


def test_query_agent_skips_unreachable_node(client):
    """
    Fault tolerance: if a node in the itinerary is down, QueryAgent records it
    in skipped_nodes and still completes the rest of its itinerary.
    """
    # Grab a real peer URL known to Node 1 (works in both Docker Compose and Proxmox)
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
    assert len(data["visited"]) == 2  # Node 1 + valid_peer
    skipped_urls = [s["url"] for s in data["state"].get("skipped_nodes", [])]
    assert dead_url in skipped_urls


def test_notification_dispatch_normal_flow(client):
    """
    End-to-end dispatch: subscribing, publishing, and running NotificationDispatchAgent
    transitions queued notifications to 'sent'.
    """
    run_id = uuid.uuid4().hex[:8]
    artist = f"dispatch_artist_{run_id}"
    sub1, sub2 = f"sub1_{run_id}", f"sub2_{run_id}"

    for sub in (sub1, sub2):
        r = client.post(
            f"{NODES[0]}/subscribe",
            json={"subscriber_id": sub, "target_type": "artist", "target_value": artist, "action": "follow"},
        )
        assert r.status_code == 200

    pub = client.post(
        f"{NODES[0]}/publish",
        data={"artist": artist, "title": f"Dispatch Piece {run_id}", "tags": "dispatch"},
        files={"image": ("art.png", TINY_PNG, "image/png")},
    )
    assert pub.status_code == 200
    art_id = pub.json()["artwork_id"]

    # Run dispatch agent on Node 1
    disp = client.post(f"{NODES[0]}/agent/dispatch")
    assert disp.status_code == 200
    assert disp.json()["status"] == "completed"
    assert f"{sub1}:{art_id}" in disp.json()["dispatched_ids"]
    assert f"{sub2}:{art_id}" in disp.json()["dispatched_ids"]

    # Confirm both inboxes show status == 'sent'
    for sub in (sub1, sub2):
        inbox = client.get(f"{NODES[0]}/notifications/{sub}").json()["notifications"]
        matching = [n for n in inbox if n["artwork_id"] == art_id]
        assert len(matching) == 1
        assert matching[0]["status"] == "sent"


def test_notification_dispatch_crash_recovery(client):
    """
    Simulates Node 1 crashing mid-batch after dispatching 2 of 4 notifications:
    1. Replicates a stale 'running' checkpoint to Node 2 (2 done, 2 pending).
    2. Triggers /agent/recover on Node 2.
    3. Verifies Node 2 resumes from item #3, finishes all 4 with zero duplicates,
       and marks the checkpoint 'completed' so a second recover call is a no-op.
    """
    run_id = uuid.uuid4().hex[:8]
    agent_id = f"crash-agent-{run_id}"
    art_id = f"art-{run_id}"
    now = time.time()

    batch = [
        {"id": f"u{i}_{run_id}:{art_id}", "subscriber_id": f"u{i}_{run_id}", "artwork_id": art_id, "artist": "tatsuki", "title": "Crash Test", "created_at": now}
        for i in range(1, 5)
    ]

    # Simulate stale checkpoint replicated to Node 2 before Node 1 died
    stale_checkpoint = {
        "agent_id": agent_id,
        "agent_class": "NotificationDispatchAgent",
        "origin_node": "node-1",
        "owner_node": "crashed-node-1",
        "itinerary": [],
        "status": "running",
        "updated_at": now - 30.0,  # 30 seconds stale
        "state": {
            "batch": batch,
            "dispatched_ids": [batch[0]["id"], batch[1]["id"]],  # First 2 already sent
            "peer_urls": [],
            "delay_per_item": 0.0,
        },
    }

    ckpt_res = client.post(f"{NODES[1]}/agent/checkpoint", json=stale_checkpoint)
    assert ckpt_res.status_code == 200

    # Trigger recovery on surviving Node 2
    rec_res = client.post(f"{NODES[1]}/agent/recover", params={"stale_seconds": 5.0})
    assert rec_res.status_code == 200
    recovered = [a for a in rec_res.json()["recovered_agents"] if a["agent_id"] == agent_id]
    assert len(recovered) == 1
    assert recovered[0]["status"] == "completed"
    assert recovered[0]["previous_owner"] == "crashed-node-1"
    assert recovered[0]["total_dispatched"] == 4

    # Verify the 2 previously-unsent notifications were delivered on Node 2
    for item in batch[2:]:
        inbox = client.get(f"{NODES[1]}/notifications/{item['subscriber_id']}").json()["notifications"]
        assert any(n["id"] == item["id"] and n["status"] == "sent" for n in inbox)

    # Verify the first 2 were NOT duplicated on Node 2
    for item in batch[:2]:
        inbox = client.get(f"{NODES[1]}/notifications/{item['subscriber_id']}").json()["notifications"]
        assert not any(n["id"] == item["id"] for n in inbox)

    # Second recovery call should be a no-op (agent is already 'completed')
    rec_again = client.post(f"{NODES[1]}/agent/recover", params={"stale_seconds": 5.0})
    assert not any(a["agent_id"] == agent_id for a in rec_again.json()["recovered_agents"])