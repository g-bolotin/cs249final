import os
import tempfile
import sqlite3
from fastapi.testclient import TestClient
import base64
import time
import uuid

# Run 'python -m pytest -v' in terminal while in root directory
# (make sure pytest is installed: pip install pytest httpx)

# Point DB and images to a temporary folder before importing the app
temp_dir = tempfile.mkdtemp()
os.environ["DB_PATH"] = os.path.join(temp_dir, "test_node.db")
os.environ["IMAGE_DIR"] = os.path.join(temp_dir, "images")
os.environ["NODE_ID"] = "test-node-1"

from app.main import app
from app.auth import get_current_active_user, User

app.dependency_overrides[get_current_active_user] = lambda: User(username="test-user") #account for testing purposes

client = TestClient(app)

def test_health_endpoint():
    res = client.get("/health")
    assert res.status_code == 200
    assert res.json()["node_id"] == "test-node-1"

def test_publish_and_sqlite_storage():
    fake_image = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR"
    res = client.post(
        "/publish",
        data={
            "artist": "tatsuki",
            "title": "chainsaw_sketch",
            "tags": "franchise:csm,author:fujimoto,user:sketch"
        },
        files={"image": ("sketch.png", fake_image, "image/png")}
    )
    assert res.status_code == 200
    art_id = res.json()["artwork_id"]

    # Verify SQLite records were created
    with sqlite3.connect(os.environ["DB_PATH"]) as conn:
        art = conn.execute("SELECT artist, title FROM artworks WHERE id=?", (art_id,)).fetchone()
        tags = conn.execute("SELECT tag_type, tag_value FROM tags WHERE artwork_id=?", (art_id,)).fetchall()
        logs = conn.execute("SELECT count(*) FROM message_log WHERE endpoint='/publish'").fetchone()[0]

    assert art == ("tatsuki", "chainsaw_sketch")
    assert ("franchise", "csm") in tags
    assert logs >= 1

def test_stub_endpoints():
    # /subscribe expects a valid SubscriptionRequest payload
    res = client.post("/subscribe", json={
        "subscriber_id": "user_test",
        "target_type": "artist",
        "target_value": "daft_punk",
        "action": "follow"
    })
    assert res.status_code == 200

    # /agent expects a registered MobileAgent payload
    res = client.post("/agent", json={
        "agent_class": "QueryAgent",
        "origin_node": "test-node",
        "itinerary": [],
        "state": {"tag": "csm"}
    })
    assert res.status_code == 200

    # Test unregistered class prevention
    bad_res = client.post("/agent", json={
        "agent_class": "MaliciousAgent",
        "origin_node": "test-node",
        "itinerary": []
    })
    assert bad_res.status_code == 400


TINY_PNG = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
    b"\x08\x06\x00\x00\x00\x1f\x15\xc4\x89\x00\x00\x00\nIDATx\x9cc\x00\x01"
    b"\x00\x00\x05\x00\x01\r\n-\xb4\x00\x00\x00\x00IEND\xaeB`\x82"
)


def test_gossip_publish_replicates_image_tags_and_notifies():
    """
    Verifies POST /gossip persists replicated artwork metadata, tags, and
    Base64 image data, triggers local subscriber notifications, and ignores duplicates.
    """
    run_id = uuid.uuid4().hex[:8]
    artist = f"gossip_artist_{run_id}"
    subscriber = f"sub_{run_id}"
    art_id = f"remote-art-{run_id}"
    tag_val = f"gossiptag_{run_id}"

    # 1. Local user subscribes to the artist
    sub_res = client.post("/subscribe", json={
        "subscriber_id": subscriber,
        "target_type": "artist",
        "target_value": artist,
        "action": "follow",
    })
    assert sub_res.status_code == 200

    # 2. Simulate receiving a PUBLISH payload via gossip (with tags + Base64 image)
    payload = {
        "event_type": "PUBLISH",
        "from": "peer-node-2",
        "artwork_id": art_id,
        "artist": artist,
        "title": f"Synced Work {run_id}",
        "timestamp": time.time(),
        "tags": [["franchise", tag_val], ["user", "synced"]],
        "image_filename": f"{art_id}_tiny.png",
        "image_b64": base64.b64encode(TINY_PNG).decode("ascii"),
    }
    res = client.post("/gossip", json=payload)
    assert res.status_code == 200
    assert res.json()["status"] == "gossip_processed"

    # 3. Artwork should be searchable by its gossiped tag and have a live image_url
    search_res = client.get("/artworks", params={"q": tag_val})
    assert search_res.status_code == 200
    matches = [a for a in search_res.json()["artworks"] if a["artwork_id"] == art_id]
    assert len(matches) == 1
    assert f"franchise:{tag_val}" in matches[0]["tags"]
    assert "synced" in matches[0]["tags"]
    assert matches[0]["image_url"] == f"/images/{art_id}_tiny.png"

    # 4. Local subscriber should have 1 queued notification
    inbox = client.get(f"/notifications/{subscriber}").json()["notifications"]
    assert len(inbox) == 1
    assert inbox[0]["artwork_id"] == art_id
    assert inbox[0]["status"] == "queued"

    # 5. Re-sending the exact same gossip payload should be a no-op (no duplicates)
    dup_res = client.post("/gossip", json=payload)
    assert dup_res.status_code == 200
    inbox_after = client.get(f"/notifications/{subscriber}").json()["notifications"]
    assert len(inbox_after) == 1
    tags_after = [
        a["tags"] for a in client.get("/artworks", params={"q": tag_val}).json()["artworks"]
        if a["artwork_id"] == art_id
    ][0]
    assert len(tags_after) == 2


def test_gossip_heartbeat_ping_wanted_ids_and_leave():
    """
    Verifies POST /heartbeat merges incoming peers, requests missing artwork IDs
    via wanted_ids, and marks peers dead on a 'leave' message.
    """
    run_id = uuid.uuid4().hex[:8]
    peer_addr = f"100.64.0.99:{8100 + int(run_id[:2], 16) % 500}"
    peer_id = f"peer-{run_id}"
    missing_art_id = f"missing-art-{run_id}"

    # 1. Send a heartbeat ping advertising a new peer and an unseen artwork ID
    ping_res = client.post("/heartbeat", json={
        "type": "ping",
        "from": peer_id,
        "ip": peer_addr,
        "heartbeat_sequence": 1,
        "peers": {peer_addr: {"id": peer_id}},
        "ids": [missing_art_id],
    })
    assert ping_res.status_code == 200
    pong = ping_res.json()
    assert pong["type"] == "pong"
    assert pong["heartbeat_sequence"] == 1
    assert missing_art_id in pong["wanted_ids"]

    # 2. Peer should now appear as alive in GET /members
    members = client.get("/members").json()["peers"]
    assert peer_addr in members
    assert members[peer_addr]["alive"] is True
    assert members[peer_addr]["id"] == peer_id

    # 3. Sending a 'leave' message should mark the peer offline
    leave_res = client.post("/heartbeat", json={
        "type": "leave",
        "id": peer_id,
        "ip": peer_addr,
        "heartbeat_sequence": 2,
    })
    assert leave_res.status_code == 200
    assert leave_res.json()["type"] == "ack"

    members_after = client.get("/members").json()["peers"]
    assert members_after[peer_addr]["alive"] is False
