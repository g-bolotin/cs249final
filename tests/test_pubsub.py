import os
import sqlite3
import tempfile
import uuid
from fastapi.testclient import TestClient

temp_dir = tempfile.mkdtemp()
os.environ["DB_PATH"] = os.path.join(temp_dir, "test_pubsub.db")
os.environ["IMAGE_DIR"] = os.path.join(temp_dir, "images")
os.environ["NODE_ID"] = "test-node-b"

from app.db import init_db
from app.main import app

init_db()
client = TestClient(app)

TINY_PNG = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR"


def auth_headers(username: str, password: str = "testpass123") -> dict[str, str]:
    client.post("/register", json={"username": username, "password": password})
    res = client.post("/token", data={"username": username, "password": password})
    assert res.status_code == 200, f"Login failed for {username}: {res.text}"
    return {"Authorization": f"Bearer {res.json()['access_token']}"}


def test_tables_exist():
    with sqlite3.connect(os.environ["DB_PATH"]) as conn:
        tables = {
            row[0]
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
    for expected in {"artworks", "tags", "message_log", "subscriptions", "notifications", "agent_checkpoints", "users"}:
        assert expected in tables


def test_subscription_and_notification_flow():
    run_id = uuid.uuid4().hex[:6]
    sub_id = f"alice_{run_id}"
    artist_name = f"tatsuki_{run_id}"

    sub_headers = auth_headers(sub_id)
    artist_headers = auth_headers(artist_name)

    # Subscribe as alice
    sub_res = client.post(
        "/subscribe",
        headers=sub_headers,
        json={
            "subscriber_id": sub_id,
            "target_type": "artist",
            "target_value": artist_name,
            "action": "follow",
        },
    )
    assert sub_res.status_code == 200
    assert sub_res.json()["status"] == "subscribed"

    with sqlite3.connect(os.environ["DB_PATH"]) as conn:
        saved_sub = conn.execute(
            "SELECT subscriber_id, target_type, target_value FROM subscriptions WHERE subscriber_id=?",
            (sub_id,),
        ).fetchone()
    assert saved_sub == (sub_id, "artist", artist_name)

    # Publish as tatsuki
    pub_res = client.post(
        "/publish",
        headers=artist_headers,
        data={
            "artist": artist_name,
            "title": "csm_chapter_sketch",
            "tags": "franchise:csm,user:sketch",
        },
        files={"image": ("sketch.png", TINY_PNG, "image/png")},
    )
    assert pub_res.status_code == 200
    data = pub_res.json()
    assert data["notified_count"] == 1
    art_id = data["artwork_id"]

    # Check alice's notification inbox
    notif_res = client.get(f"/notifications/{sub_id}", headers=sub_headers)
    assert notif_res.status_code == 200
    notifs = notif_res.json()["notifications"]

    assert len(notifs) == 1
    assert notifs[0]["artist"] == artist_name
    assert notifs[0]["title"] == "csm_chapter_sketch"
    assert notifs[0]["status"] == "queued"
    assert notifs[0]["artwork_id"] == art_id


def test_unfollow_action():
    run_id = uuid.uuid4().hex[:6]
    sub_id = f"bob_{run_id}"
    artist_name = f"range_murata_{run_id}"
    sub_headers = auth_headers(sub_id)

    client.post(
        "/subscribe",
        headers=sub_headers,
        json={
            "subscriber_id": sub_id,
            "target_type": "artist",
            "target_value": artist_name,
            "action": "follow",
        },
    )

    unsub_res = client.post(
        "/subscribe",
        headers=sub_headers,
        json={
            "subscriber_id": sub_id,
            "target_type": "artist",
            "target_value": artist_name,
            "action": "unfollow",
        },
    )
    assert unsub_res.status_code == 200
    assert unsub_res.json()["status"] == "unsubscribed"

    with sqlite3.connect(os.environ["DB_PATH"]) as conn:
        count = conn.execute(
            "SELECT count(*) FROM subscriptions WHERE subscriber_id=?",
            (sub_id,),
        ).fetchone()[0]
    assert count == 0