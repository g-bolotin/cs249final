import uuid
from abc import ABC, abstractmethod
from typing import Any, Dict, List, Type
import httpx
from app.db import get_connection
import json
import time


# Whitelisted registry of allowed agent classes (prevents arbitrary code execution)
# Only pre-approved classes can be passed JSON parameters
# JSON instead of bytecode or Python pickle: data only, no executable code passed over network
AGENT_REGISTRY: Dict[str, Type["MobileAgent"]] = {}

# Decorator
def register_agent(cls: Type["MobileAgent"]) -> Type["MobileAgent"]:
    """Decorator to register a MobileAgent subclass in the safe whitelist."""
    AGENT_REGISTRY[cls.__name__] = cls
    return cls

# Abstract Agent Class
class MobileAgent(ABC):
    """
    Base class for all mobile agents.
    Agents travel between nodes as JSON payloads containing:
    - agent_class: whitelisted class name
    - origin_node: URL of the node that spawned the agent
    - itinerary: remaining node URLs to visit
    - visited: trace of nodes already visited
    - state: mutable dict carrying query params, accumulated results, or checkpoints
    """

    def __init__(
        self,
        origin_node: str,
        itinerary: List[str],
        state: Dict[str, Any] | None = None,
        agent_id: str | None = None,
        visited: List[str] | None = None,
        status: str = "running",
    ):
        self.agent_id = agent_id or str(uuid.uuid4())
        self.origin_node = origin_node.rstrip("/")
        self.itinerary = [url.rstrip("/") for url in itinerary]
        self.visited = visited or []
        self.state = state if state is not None else {}
        self.status = status

    @abstractmethod
    def execute_local(self, node_id: str) -> None:
        """
        Runs on the current host VM using local resources (such as the local SQLite database).
        Subclasses update self.state with results or progress.
        """
        pass

    def next_hop(self) -> str | None:
        """Pops and returns the next node URL in the itinerary, or None if finished."""
        if self.itinerary:
            return self.itinerary.pop(0)
        return None

    def to_dict(self) -> Dict[str, Any]:
        """Serializes the agent into a JSON-safe payload for passing via HTTP."""
        return {
            "agent_id": self.agent_id,
            "agent_class": self.__class__.__name__,
            "origin_node": self.origin_node,
            "itinerary": self.itinerary,
            "visited": self.visited,
            "state": self.state,
            "status": self.status,
        }

    @classmethod
    def from_dict(cls, payload: Dict[str, Any]) -> "MobileAgent":
        """
        Reconstructs mobile agent from incoming JSON payload.
        Rejects any agent_class not explicitly registered in AGENT_REGISTRY.
        """
        agent_class_name = payload.get("agent_class")
        if agent_class_name not in AGENT_REGISTRY:
            raise ValueError(f"Unregistered or disallowed agent class: '{agent_class_name}'")

        agent_cls = AGENT_REGISTRY[agent_class_name]
        return agent_cls(
            origin_node=payload["origin_node"],
            itinerary=payload.get("itinerary", []),
            state=payload.get("state", {}),
            agent_id=payload.get("agent_id"),
            visited=payload.get("visited", []),
            status=payload.get("status", "running"),
        )


async def run_and_migrate_agent(agent: MobileAgent, current_node_id: str) -> Dict[str, Any]:
    """
    Executes the agent locally on this VM, then migrates it to the next
    reachable node in its itinerary. Skips unreachable VMs.
    """
    # Execute local logic on this VM
    agent.execute_local(current_node_id)
    agent.visited.append(current_node_id)

    # Try migrating to the next hop in the itinerary
    async with httpx.AsyncClient(timeout=3.0) as client:
        while agent.itinerary:
            next_url = agent.next_hop()
            try:
                res = await client.post(f"{next_url}/agent", json=agent.to_dict())

                # Migration succeeded, return the final result propagated back
                if res.status_code == 200:
                    return res.json()
                else:
                    agent.state.setdefault("skipped_nodes", []).append(
                        {"url": next_url, "reason": f"HTTP {res.status_code}"}
                    )
            # If a VM is down, record it and continue to the next hop
            except (httpx.RequestError, httpx.TimeoutException) as e:
                agent.state.setdefault("skipped_nodes", []).append(
                    {"url": next_url, "reason": str(e)}
                )

    # End of itinerary, mark complete and return final state to agent origin
    agent.status = "completed"
    return agent.to_dict()

# Build mobile agent for querying from the abstract class
@register_agent
class QueryAgent(MobileAgent):
    """
    Migrates across nodes, executes local SQLite tag/artist search
    on each VM, and aggregates deduplicated metadata into result set.
    """

    # Populated template function for local execution specified by abstract MobileAgent
    def execute_local(self, node_id: str) -> None:
        q = (self.state.get("q") or "").strip()
        tag = (self.state.get("tag") or "").strip()
        artist = (self.state.get("artist") or "").strip()
        title = (self.state.get("title") or "").strip()
        results = self.state.setdefault("results", {})
        node_stats = self.state.setdefault("node_stats", {})

        conditions = []
        params = []

        # Search by keyword, tag, title, or artist instead of only by tag
        if q:
            like = f"%{q}%"
            conditions.append(
                "(a.title LIKE ? OR a.artist LIKE ? OR t.tag_value LIKE ? OR (t.tag_type || ':' || t.tag_value) LIKE ?)"
            )
            params.extend([like, like, like, like])
        if tag:
            like = f"%{tag}%"
            conditions.append("(t.tag_value LIKE ? OR (t.tag_type || ':' || t.tag_value) LIKE ?)")
            params.extend([like, like])
        if artist:
            conditions.append("a.artist LIKE ?")
            params.append(f"%{artist}%")
        if title:
            conditions.append("a.title LIKE ?")
            params.append(f"%{title}%")

        where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = f"""
                    SELECT DISTINCT a.id, a.artist, a.title, a.file_path, a.created_at
                    FROM artworks a
                    LEFT JOIN tags t ON a.id = t.artwork_id
                    {where_clause}
                    ORDER BY a.created_at DESC
                """

        with get_connection() as conn:
            rows = conn.execute(sql, params).fetchall()
            node_stats[node_id] = len(rows)

            # Deduplication and results aggregation
            for art_id, art_artist, art_title, file_path, created_at in rows:
                if art_id not in results:
                    tag_rows = conn.execute(
                        "SELECT tag_type, tag_value FROM tags WHERE artwork_id = ?",
                        (art_id,),
                    ).fetchall()
                    results[art_id] = {
                        "artwork_id": art_id,
                        "artist": art_artist,
                        "title": art_title,
                        "tags": [t_val if t_type == "user" else f"{t_type}:{t_val}" for t_type, t_val in tag_rows],
                        "created_at": created_at,
                        "found_on": [node_id],
                    }

                # Track every VM that holds a replica of this artwork
                elif node_id not in results[art_id]["found_on"]:
                    results[art_id]["found_on"].append(node_id)


# Notification Agent Helpers
def save_checkpoint_local(
    agent_id: str,
    agent_class: str,
    origin_node: str,
    owner_node: str,
    state: Dict[str, Any],
    itinerary: List[str],
    status: str,
    updated_at: float | None = None,
) -> Dict[str, Any]:
    """Updates and inserts agent checkpoint locally, keeping whichever version has more progress."""

    # Timestamp
    ts = updated_at or time.time()

    # Payload
    payload = {
        "agent_id": agent_id,
        "agent_class": agent_class,
        "origin_node": origin_node,
        "owner_node": owner_node,
        "state": state,
        "itinerary": itinerary,
        "status": status,
        "updated_at": ts,
    }
    # Retrieve existing agent checkpoint, otherwise create and insert
    with get_connection() as conn:
        existing = conn.execute(
            "SELECT state, status, updated_at FROM agent_checkpoints WHERE agent_id = ?",
            (agent_id,),
        ).fetchone()
        if existing:
            prev_state = json.loads(existing[0])
            prev_done = len(prev_state.get("dispatched_ids", []))
            new_done = len(state.get("dispatched_ids", []))
            # Ignore older checkpoints unless the new one has more progress or finishes the job
            if existing[1] == "completed" or (new_done < prev_done and status != "completed"):
                return payload

        conn.execute(
            """
            INSERT OR REPLACE INTO agent_checkpoints
            (agent_id, agent_class, origin_node, owner_node, state, itinerary, status, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                agent_id,
                agent_class,
                origin_node,
                owner_node,
                json.dumps(state),
                json.dumps(itinerary),
                status,
                ts,
            ),
        )
    return payload


def replicate_checkpoint(payload: Dict[str, Any], peer_urls: List[str]) -> None:
    """Best effort replication of the checkpoint to peer VMs for recovery if a crash occurs."""
    with httpx.Client(timeout=1.5) as client:
        for url in peer_urls:
            clean = url.rstrip("/")
            try:
                client.post(f"{clean}/agent/checkpoint", json=payload)
            except httpx.RequestError:
                pass


# Mobile Agent class for sending notifications to users
@register_agent
class NotificationDispatchAgent(MobileAgent):
    """
    Dispatches queued notification batch and checkpoints progress to
    local SQLite database + peer replicas after every send. If host VM dies mid-batch,
    another node resumes from the last checkpoint without duplicating sends.
    """

    # Populated template function for local execution specified by abstract MobileAgent
    def execute_local(self, node_id: str) -> None:
        batch = self.state.get("batch")
        dispatched_ids: List[str] = self.state.setdefault("dispatched_ids", [])
        peer_urls: List[str] = self.state.get("peer_urls", [])
        delay: float = float(self.state.get("delay_per_item", 0.0))

        # If no explicit batch was passed, load all local queued notifications
        if batch is None:
            with get_connection() as conn:
                rows = conn.execute(
                    """
                    SELECT id, subscriber_id, artwork_id, artist, title, created_at
                    FROM notifications
                    WHERE status = 'queued'
                    ORDER BY created_at ASC
                    """
                ).fetchall()
            batch = [
                {
                    "id": r[0],
                    "subscriber_id": r[1],
                    "artwork_id": r[2],
                    "artist": r[3],
                    "title": r[4],
                    "created_at": r[5],
                }
                for r in rows
            ]
            self.state["batch"] = batch

        for item in batch:
            notif_id = item["id"]
            # Already sent before failover, skip to avoid dupes
            if notif_id in dispatched_ids:
                continue

            # Optional delay for live VM crash demos (provides capability to power off a VM mid-batch)
            if delay > 0:
                time.sleep(delay)

            # Mark notification as sent in local database (update/insert in case recovery runs on a peer VM)
            with get_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO notifications (id, subscriber_id, artwork_id, artist, title, status, created_at)
                    VALUES (?, ?, ?, ?, ?, 'sent', ?)
                    ON CONFLICT(id) DO UPDATE SET status = 'sent'
                    """,
                    (
                        notif_id,
                        item["subscriber_id"],
                        item["artwork_id"],
                        item["artist"],
                        item["title"],
                        item.get("created_at", time.time()),
                    ),
                )

            dispatched_ids.append(notif_id)
            self.state["last_dispatched_by"] = node_id

            # Checkpoint after every send and replicate to peers
            ckpt = save_checkpoint_local(
                agent_id=self.agent_id,
                agent_class=self.__class__.__name__,
                origin_node=self.origin_node,
                owner_node=node_id,
                state=self.state,
                itinerary=self.itinerary,
                status="running",
            )
            replicate_checkpoint(ckpt, peer_urls)

        # Batch finished, write completed checkpoint
        self.status = "completed"
        final_ckpt = save_checkpoint_local(
            agent_id=self.agent_id,
            agent_class=self.__class__.__name__,
            origin_node=self.origin_node,
            owner_node=node_id,
            state=self.state,
            itinerary=self.itinerary,
            status="completed",
        )
        replicate_checkpoint(final_ckpt, peer_urls)