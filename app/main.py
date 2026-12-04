import os
import time
import uuid
import json
import sqlite3
import logging
import threading
from app.gossip_protocol import Gossip
from fastapi import FastAPI, UploadFile, File, Form, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from app.db import init_db, get_connection
from pydantic import BaseModel
from fastapi.middleware.cors import CORSMiddleware
from app.agents import MobileAgent, QueryAgent, NotificationDispatchAgent, run_and_migrate_agent, save_checkpoint_local
from typing import Annotated
from fastapi import Depends, FastAPI
from fastapi.security import OAuth2PasswordBearer
from pydantic import BaseModel
from app.auth import router as auth_router, get_current_active_user, User

import base64

# Node/Peer IDs
NODE_ID = os.getenv("NODE_ID", "node-local")
SEED_PEERS = [p for p in os.getenv("SEED_PEERS", "").split(",") if p]

# Image directory
IMAGE_DIR = os.getenv("IMAGE_DIR", "/data/images")

os.makedirs(IMAGE_DIR, exist_ok=True)
init_db()


# For serving UI
STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")

# Logging
logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger("art-node")

def log_event(direction: str, endpoint: str, payload: dict):
    ts = time.time()
    entry = {
        "timestamp": ts,
        "node_id": NODE_ID,
        "direction": direction,
        "endpoint": endpoint,
        "payload": payload
    }
    
    logger.info(json.dumps(entry))
    with get_connection() as conn:
        conn.execute(
            "INSERT OR REPLACE INTO message_log VALUES (?, ?, ?, ?, ?)",
            (str(uuid.uuid4()), direction, endpoint, ts, json.dumps(payload))
        )


# FastAPI Initialization and Local Image Directory Mounting
# TODO: Change title to whatever we decide to name the project
app = FastAPI(title=f"Pub/Sub Art Node ({NODE_ID})")
app.mount("/images", StaticFiles(directory=IMAGE_DIR), name="images")
# Authentication through fastapi and grabbed from auth.py
app.include_router(auth_router) # our router standin from fastapi

# Allow UI fetching across multiple VMs
# By default, browsers apply the Same-Origin Policy, which blocks JavaScript loaded from one address
# from sending fetch() requests to a different IP address or port.
# Enabling CORS adds an HTTP response header (Access-Control-Allow-Origin) that allows the webpage to
# directly send messages to the user
app.add_middleware(
    CORSMiddleware,
    allow_origin_regex=r"^https?://(localhost|127\.0\.0\.1|.*\.tail1d2ce2\.ts\.net|art-node-\d+)(:\d+)?$",
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Helper Functions
def queue_local_notifs(artwork_id: str, artist: str, title: str) -> list[str]:
    """
    Checks subscriptions table for anyone following specified artist
    or work. Inserts a 'queued' notification for each match.
    """
    ts = time.time()
    notified_users = []

    with get_connection() as conn:
        # Look up artist or work in subscriptions
        # DISTINCT so that if a user follows an artist and their specific work, they'll only get 1 update
        rows = conn.execute(
            """
            SELECT DISTINCT subscriber_id FROM subscriptions
            WHERE (target_type = 'artist' AND target_value = ?)
               OR (target_type = 'work' AND target_value = ?)
            """,
            (artist, artwork_id)
        ).fetchall()

        # Create notification and queue into user inbox
        for (sub_id,) in rows:
            # Deterministic ID prevents duplicate notifications if a gossip message is processed twice
            notif_id = f"{sub_id}:{artwork_id}"
            cursor = conn.execute(
                "INSERT OR IGNORE INTO notifications VALUES (?, ?, ?, ?, ?, 'queued', ?)",
                (notif_id, sub_id, artwork_id, artist, title, ts)
            )
            if cursor.rowcount > 0:
                notified_users.append(sub_id)

    # Log upon queueing notifs
    if notified_users:
        log_event("INTERNAL", "queue_notifications", {
            "artwork_id": artwork_id,
            "artist": artist,
            "notified_subscribers": notified_users
        })
    return notified_users

# Allows mobile agent functions to pull from living nodes marked in gossip instead of static list
def get_live_peer_urls() -> list[str]:
    with gossip_node.lock:
        live = [
            p if p.startswith("http") else f"http://{p}"
            for p, info in gossip_node.peers.items()
            if info["alive"]
        ]
    return live or [p if p.startswith("http") else f"http://{p}" for p in SEED_PEERS]

# GET Endpoints
# Serving UI
@app.get("/")
async def serve_ui():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))

# For node health checking
@app.get("/health")
async def health():
    log_event("RECV", "/health", {"status": "ok"})
    return {"node_id": NODE_ID, "status": "healthy", "peers": SEED_PEERS, "timestamp": time.time()}

# Get subscriber's notif inbox
@app.get("/notifications/{subscriber_id}")
async def get_notifs(subscriber_id: str, current_user: Annotated[User, Depends(get_current_active_user)]):
    # Prevent user from viewing others' notifs
    if subscriber_id != current_user.username:
        raise HTTPException(status_code=403, detail="Cannot view another user's notifications")

    with get_connection() as conn:
        rows = conn.execute(
            """
            SELECT id, artwork_id, artist, title, status, created_at
            FROM notifications
            WHERE subscriber_id = ?
            ORDER BY created_at DESC
            """,
            (subscriber_id,)
        ).fetchall()

    results = [
        {
            "id": r[0],
            "artwork_id": r[1],
            "artist": r[2],
            "title": r[3],
            "status": r[4],
            "created_at": r[5]
        }
        for r in rows
    ]
    return {"node_id": NODE_ID, "subscriber_id": subscriber_id, "notifications": results}

# Get artworks, also allows querying by tag
@app.get("/artworks")
async def list_artworks(q: str | None = None):
    query = (q or "").strip()
    with get_connection() as conn:
        if query:
            like = f"%{query}%"
            rows = conn.execute(
                """
                SELECT DISTINCT a.id, a.artist, a.title, a.file_path, a.created_at
                FROM artworks a
                LEFT JOIN tags t ON a.id = t.artwork_id
                WHERE a.title LIKE ?
                   OR a.artist LIKE ?
                   OR t.tag_value LIKE ?
                   OR (t.tag_type || ':' || t.tag_value) LIKE ?
                ORDER BY a.created_at DESC
                """,
                (like, like, like, like)
            ).fetchall()
        else:
            rows = conn.execute(
                """
                SELECT id, artist, title, file_path, created_at
                FROM artworks
                ORDER BY created_at DESC
                """
            ).fetchall()

        artworks = []
        for art_id, artist, title, file_path, created_at in rows:
            tag_rows = conn.execute(
                "SELECT tag_type, tag_value FROM tags WHERE artwork_id = ?",
                (art_id,)
            ).fetchall()

            # Build a browser-accessible URL only if the image file exists locally.
            # If an artwork arrived via gossip without the raw image file,
            # image_url returns None so the UI shows a placeholder instead of a broken image icon.
            image_url = None
            if file_path and file_path != "gossiped_metadata_only" and os.path.exists(file_path):
                image_url = f"/images/{os.path.basename(file_path)}"

            artworks.append({
                "artwork_id": art_id,
                "artist": artist,
                "title": title,
                "image_url": image_url,
                # Omit the default "user:" prefix unless actually a user
                # Keep namespaces like "franchise:csm"
                "tags": [t_val if t_type == "user" else f"{t_type}:{t_val}" for t_type, t_val in tag_rows],
                "created_at": created_at
            })

    return {"node_id": NODE_ID, "artworks": artworks}


# Mobile agent query result retrieval
@app.get("/agent/query")
async def launch_query_agent(
    q: str | None = None,
    tag: str | None = None,
    artist: str | None = None,
    title: str | None = None,
):
    """
    Creates QueryAgent on this node and sends it across all known SEED_PEERS
    to gather cluster-wide search result.
    """
    # Nodes to visit for information retrieval
    # Nodes popped as visited
    itinerary = [
        p if p.startswith("http") else f"http://{p}"
        for p in get_live_peer_urls() # live SEED_PEERS
    ]
    # Agent object with specified tag/artist to query for
    agent = QueryAgent(
        origin_node=NODE_ID,
        itinerary=itinerary,
        state={"q": q, "tag": tag, "artist": artist, "title": title},
    )

    # Log agent creation and node path it will take
    log_event("SEND", "/agent/query", {
        "agent_id": agent.agent_id,
        "tag": tag,
        "artist": artist,
        "itinerary": itinerary,
    })

    # Wait for aggregated results (non-blocking)
    result = await run_and_migrate_agent(agent, NODE_ID)

    # Sort artworks by newest first
    artworks = sorted(
        result["state"].get("results", {}).values(),
        key=lambda a: a["created_at"],
        reverse=True,
    )

    return {
        "agent_id": result["agent_id"],
        "origin_node": NODE_ID,
        "status": result["status"],
        "visited": result["visited"],
        "skipped_nodes": result["state"].get("skipped_nodes", []),
        "node_stats": result["state"].get("node_stats", {}),
        "total_results": len(artworks),
        "artworks": artworks,
    }


# POST Endpoints
# Publish artwork
@app.post("/publish")
async def publish(
    current_user: Annotated[User, Depends(get_current_active_user)], #our login grabber
    title: str = Form(...),
    tags: str = Form(...), # comma-separated e.g. "franchise:journey,author:thatgamecompany,user:fantasylover"
    image: UploadFile = File(...),
    artist: str | None = Form(None),
):
    artist = current_user.username

    # Pull image file
    art_id = str(uuid.uuid4())
    ts = time.time()
    file_path = os.path.join(IMAGE_DIR, f"{art_id}_{image.filename}")
    with open(file_path, "wb") as f:
        f.write(await image.read())

    # Attach tags
    tag_list = [t.strip() for t in tags.split(",") if t.strip()]
    with get_connection() as conn:
        conn.execute("INSERT INTO artworks VALUES (?, ?, ?, ?, ?)", (art_id, artist, title, file_path, ts))
        for t in tag_list:
            parts = t.split(":", 1)
            t_type = parts[0] if len(parts) > 1 else "user"
            t_val = parts[1] if len(parts) > 1 else parts[0]
            conn.execute("INSERT INTO tags VALUES (?, ?, ?)", (art_id, t_type, t_val))

    # Trigger local notifications for anyone on this node following the artist or work
    notified = queue_local_notifs(art_id, artist, title)

    # Log publish and execute
    log_event("RECV", "/publish", {"artwork_id": art_id, "artist": artist, "tags": tag_list, "notified_count": len(notified)})
    return {"artwork_id": art_id, "node_id": NODE_ID, "stored_at": ts, "notified_count": len(notified)}

# Subscribe to a post
class SubscriptionRequest(BaseModel):
    subscriber_id: str | None = None
    target_type: str  # Must be "artist" or "work"
    target_value: str
    action: str = "follow"  # follow or unfollow

#handles subscriptions based on who is the current user for a given node
@app.post("/subscribe")
async def subscribe(req: SubscriptionRequest, current_user: Annotated[User, Depends(get_current_active_user)]):
    subscriber_id = current_user.username

    # Request integrity check
    if req.target_type not in ("artist", "work"):
        raise HTTPException(status_code=400, detail="target_type must be 'artist' or 'work'")
    if req.action not in ("follow", "unfollow"):
        raise HTTPException(status_code=400, detail="action must be 'follow' or 'unfollow'")

    ts = time.time()
    with get_connection() as conn:
        # Add Follow into subscriptions db
        if req.action == "follow":
            conn.execute(
                "INSERT OR IGNORE INTO subscriptions VALUES (?, ?, ?, ?)",
                (subscriber_id, req.target_type, req.target_value, ts)
            )
        # Otherwise unfollow (remove from subscriptions)
        else:
            conn.execute(
                "DELETE FROM subscriptions WHERE subscriber_id=? AND target_type=? AND target_value=?",
                (subscriber_id, req.target_type, req.target_value)
            )

    # Log and send request
    payload = req.model_dump()
    log_event("RECV", "/subscribe", payload)
    return {
        "status": "subscribed" if req.action == "follow" else "unsubscribed",
        "node_id": NODE_ID,
        "subscription": payload,
        "timestamp": ts
    }

# Entry point for gossip protocol
gossip_node = Gossip(NODE_ID, os.getenv("NODE_ADDR", ""), SEED_PEERS)

@app.on_event("startup")
def start_gossiping():
    gossip_node.start()
    
@app.on_event("shutdown")
def stop_gossip():
    gossip_node.stop_gossiping()

@app.get("/members")
def gossip_train():
    with gossip_node.lock:
        peers = {p: dict(info) for p, info in gossip_node.peers.items()}
    
    return {"node_id": NODE_ID, "peers": peers}

# ping other nodes for their heartbeat + send messages and receive pong in return 
@app.post("/heartbeat")
def gossip_heartbeat(message: dict):
    return gossip_node.process_request(message)

# send and receive artwork across all nodes
@app.post("/gossip")
async def gossip(payload: dict):
    """
        Receives gossip payloads from peer nodes.
        Expected payload structure: {"event_type": "PUBLISH", "artwork_id": "...", "artist": "...", "title": "...", ...}
        """
    # Strip encoded image data to avoid dumping large chunk of data into message_log and stdout
    log_payload = {k: v for k, v in payload.items() if k != "image_b64"}
    log_payload["has_image"] = bool(payload.get("image_b64"))
    log_event("RECV", "/gossip", log_payload)

    event_type = payload.get("event_type")
    if event_type == "PUBLISH":
        art_id = payload.get("artwork_id")
        artist = payload.get("artist")
        title = payload.get("title")

        if art_id and artist and title:
            # Check if we already have this artwork stored locally (prevent dupes)
            with get_connection() as conn:
                exists = conn.execute("SELECT 1 FROM artworks WHERE id = ?", (art_id,)).fetchone()

            # If received via gossip from another node, log it locally so followers get notified
            if not exists:

                # Decode image data so it can be displayed on peer nodes, not just original uploader
                file_path = "gossiped_metadata_only"
                image_b64 = payload.get("image_b64")
                image_filename = payload.get("image_filename")

                if image_b64 and image_filename:
                    # os.path.basename prevents path-traversal filenames
                    safe_name = os.path.basename(image_filename)
                    target_path = os.path.join(IMAGE_DIR, safe_name)
                    try:
                        with open(target_path, "wb") as f:
                            f.write(base64.b64decode(image_b64))
                        file_path = target_path
                    except Exception as e:
                        logger.warning(f"Failed to decode gossiped image for {art_id}: {e}")

                with get_connection() as conn:
                    conn.execute(
                        "INSERT OR IGNORE INTO artworks VALUES (?, ?, ?, ?, ?)",
                        (art_id, artist, title, file_path, payload.get("timestamp", time.time()))
                    )
                    # Reconstruct tags on peer nodes
                    for t_type, t_val in payload.get("tags", []):
                        conn.execute(
                            "INSERT INTO tags (artwork_id, tag_type, tag_value) VALUES (?, ?, ?)",
                            (art_id, t_type, t_val)
                        )
                queue_local_notifs(art_id, artist, title)

    return {"status": "gossip_processed", "node_id": NODE_ID}

# Mobile Agent POSTs
# Entry point for mobile agent
@app.post("/agent")
async def receive_agent(payload: dict):
    """
    Receives a serialized MobileAgent, validates it against AGENT_REGISTRY,
    executes its local task on this VM, and forwards it to the next hop.
    """
    log_event("RECV", "/agent", {
        "agent_id": payload.get("agent_id"),
        "agent_class": payload.get("agent_class"),
        "remaining_hops": len(payload.get("itinerary", []))
    })

    try:
        agent = MobileAgent.from_dict(payload)
    except (ValueError, KeyError) as e:
        raise HTTPException(status_code=400, detail=str(e))

    result = await run_and_migrate_agent(agent, NODE_ID)

    log_event("SEND", "/agent", {
        "agent_id": result["agent_id"],
        "status": result["status"],
        "visited": result["visited"]
    })
    return result

# Notification agent checkpointing (recovery for mid-batch send failures)
@app.post("/agent/checkpoint")
async def receive_checkpoint(payload: dict):
    """Receives a replicated agent checkpoint from a peer VM."""
    saved = save_checkpoint_local(
        agent_id=payload["agent_id"],
        agent_class=payload["agent_class"],
        origin_node=payload["origin_node"],
        owner_node=payload["owner_node"],
        state=payload["state"],
        itinerary=payload.get("itinerary", []),
        status=payload["status"],
        updated_at=payload.get("updated_at"),
    )
    return {"status": "checkpoint_saved", "agent_id": saved["agent_id"], "node_id": NODE_ID}


# For sending notifications
@app.post("/agent/dispatch")
async def launch_dispatch_agent(delay_per_item: float = 0.0):
    """
    Creates NotificationDispatchAgent to send all local queued notifications,
    replicating checkpoints to SEED_PEERS after each send.
    """
    peer_urls = [p if p.startswith("http") else f"http://{p}" for p in get_live_peer_urls()] # live SEED_PEERS
    agent = NotificationDispatchAgent(
        origin_node=NODE_ID,
        itinerary=[],
        state={"peer_urls": peer_urls, "delay_per_item": delay_per_item},
    )

    log_event("SEND", "/agent/dispatch", {
        "agent_id": agent.agent_id,
        "delay_per_item": delay_per_item,
    })

    result = await run_and_migrate_agent(agent, NODE_ID)
    return {
        "agent_id": result["agent_id"],
        "node_id": NODE_ID,
        "status": result["status"],
        "dispatched_count": len(result["state"].get("dispatched_ids", [])),
        "dispatched_ids": result["state"].get("dispatched_ids", []),
    }


# Failure recovery for mid-batch notif send failures
@app.post("/agent/recover")
async def recover_stale_agents(stale_seconds: float = 5.0):
    """
    Scans local replicated checkpoints for any running agent whose host stopped
    updating, and relaunches it from its last checkpoint.
    """
    cutoff = time.time() - stale_seconds
    recovered = []

    # Retrieve checkpoint and check for staleness
    with get_connection() as conn:
        stale_rows = conn.execute(
            """
            SELECT agent_id, agent_class, origin_node, owner_node, state, itinerary, updated_at
            FROM agent_checkpoints
            WHERE status = 'running' AND updated_at < ?
            """,
            (cutoff,),
        ).fetchall()

    for agent_id, agent_class, origin_node, prev_owner, state_json, itin_json, _ in stale_rows:
        state = json.loads(state_json)
        # DELAY FOR DEMO ONLY: Clear so the remaining batch finishes immediately
        state["delay_per_item"] = 0.0
        state["recovered_from"] = prev_owner

        agent = MobileAgent.from_dict({
            "agent_id": agent_id,
            "agent_class": agent_class,
            "origin_node": origin_node,
            "itinerary": json.loads(itin_json),
            "state": state,
            "status": "running",
        })

        log_event("INTERNAL", "/agent/recover", {
            "agent_id": agent_id,
            "previous_owner": prev_owner,
            "already_dispatched": len(state.get("dispatched_ids", [])),
        })

        result = await run_and_migrate_agent(agent, NODE_ID)
        recovered.append({
            "agent_id": result["agent_id"],
            "previous_owner": prev_owner,
            "recovered_by": NODE_ID,
            "total_dispatched": len(result["state"].get("dispatched_ids", [])),
            "status": result["status"],
        })

    return {"node_id": NODE_ID, "recovered_agents": recovered}





