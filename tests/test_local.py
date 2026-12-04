import base64
import os
import sqlite3
import tempfile
import time
import uuid
from fastapi.testclient import TestClient

temp_dir = tempfile.mkdtemp()
os.environ["DB_PATH"] = os.path.join(temp_dir, "test_node.db")
os.environ["IMAGE_DIR"] = os.path.join(temp_dir, "images")
os.environ["NODE_ID"] = "test-node-1"

from app.db import init_db
from app.main import app

init_db()
client = TestClient(app)

TINY_PNG = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
    b"\x08\x06\x00\x00\x00\x1f\x15\xc4\x89\x00\x00\x00\nIDATx\x9cc\x00\x01"
    b"\x00\x00\x05\x00\x01\r\n-\xb4\x00\x00\x00\x00IEND\xaeB`\x82"
)


def auth_headers(username: str, password: str = "testpass123") -> dict[str, str]:
    """Registers (if needed) and logs in a user, returning Bearer auth headers."""
    client.post("/register", json={"username": username, "password": password})
    res = client.post("/token", data={"username": username, "password": password})
    assert res.status_code == 200, f"Login failed for {username}: {res.text}"
    token = res.json()["access_token"]
    return {"Authorization": f"Bearer {token}"}


def test_health_endpoint():
    res = client.get("/health")
    assert res.status_code == 200
    assert res.json()["status"] == "healthy"


def test_protected_routes_require_auth():
    pub_res = client.post(
        "/publish",
        data={"artist": "anon", "title": "blocked", "tags": "test"},
        files={"image": ("t.png", TINY_PNG, "image/png")},
    )
    assert pub_res.status_code == 401

    sub_res = client.post("/subscribe", json={
        "subscriber_id": "anon",
        "target_type": "artist",
        "target_value": "tatsuki",
        "action": "follow",
    })
    assert sub_res.status_code == 401

    notif_res = client.get("/notifications/anon")
    assert notif_res.status_code == 401


def test_publish_and_sqlite_storage():
    artist = f"tatsuki_{uuid.uuid4().hex[:6]}"
    headers = auth_headers(artist)

    res = client.post(
        "/publish",
        headers=headers,
        data={
            "artist": artist,
            "title": "chainsaw_sketch",
            "tags": "franchise:csm,author:fujimoto,user:sketch",
        },
        files={"image": ("sketch.png", TINY_PNG, "image/png")},
    )
    assert res.status_code == 200
    art_id = res.json()["artwork_id"]

    with sqlite3.connect(os.environ["DB_PATH"]) as conn:
        art = conn.execute("SELECT artist, title FROM artworks WHERE id=?", (art_id,)).fetchone()
        tags = conn.execute("SELECT tag_type, tag_value FROM tags WHERE artwork_id=?", (art_id,)).fetchall()
        logs = conn.execute("SELECT count(*) FROM message_log WHERE endpoint='/publish'").fetchone()[0]

    assert art == (artist, "chainsaw_sketch")
    assert ("franchise", "csm") in tags
    assert logs >= 1

def test_gossip_publish_replicates_image_tags_and_notifies():
    run_id = uuid.uuid4().hex[:8]
    artist = f"gossip_artist_{run_id}"
    subscriber = f"sub_{run_id}"
    art_id = f"remote-art-{run_id}"
    tag_val = f"gossiptag_{run_id}"
    sub_headers = auth_headers(subscriber)

    sub_res = client.post(
        "/subscribe",
        headers=sub_headers,
        json={
            "subscriber_id": subscriber,
            "target_type": "artist",
            "target_value": artist,
            "action": "follow",
        },
    )
    assert sub_res.status_code == 200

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

    search_res = client.get("/artworks", params={"q": tag_val})
    assert search_res.status_code == 200
    matches = [a for a in search_res.json()["artworks"] if a["artwork_id"] == art_id]
    assert len(matches) == 1
    assert f"franchise:{tag_val}" in matches[0]["tags"]
    assert "synced" in matches[0]["tags"]
    assert matches[0]["image_url"] == f"/images/{art_id}_tiny.png"

    inbox = client.get(f"/notifications/{subscriber}", headers=sub_headers).json()["notifications"]
    assert len(inbox) == 1
    assert inbox[0]["artwork_id"] == art_id
    assert inbox[0]["status"] == "queued"

    # Re-sending the same payload should not create duplicate tags or notifications
    dup_res = client.post("/gossip", json=payload)
    assert dup_res.status_code == 200
    inbox_after = client.get(f"/notifications/{subscriber}", headers=sub_headers).json()["notifications"]
    assert len(inbox_after) == 1


def test_gossip_heartbeat_ping_wanted_ids_and_leave():
    run_id = uuid.uuid4().hex[:8]
    peer_addr = f"100.64.0.99:{8100 + int(run_id[:2], 16) % 500}"
    peer_id = f"peer-{run_id}"
    missing_art_id = f"missing-art-{run_id}"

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

    members = client.get("/members").json()["peers"]
    assert peer_addr in members
    assert members[peer_addr]["alive"] is True
    assert members[peer_addr]["id"] == peer_id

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


def test_agent_endpoint():
    res = client.post("/agent", json={
        "agent_class": "QueryAgent",
        "origin_node": "test-node",
        "itinerary": [],
        "state": {"q": "csm"},
    })
    assert res.status_code == 200
    assert res.json()["status"] == "completed"