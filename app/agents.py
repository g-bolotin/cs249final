import uuid
from abc import ABC, abstractmethod
from typing import Any, Dict, List, Type
import httpx
from app.db import get_connection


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
        tag = (self.state.get("tag") or "").strip()
        artist = (self.state.get("artist") or "").strip()
        results = self.state.setdefault("results", {})
        node_stats = self.state.setdefault("node_stats", {})

        with get_connection() as conn:
            # Tag and artist provided in search query
            if tag and artist:
                rows = conn.execute(
                    """
                    SELECT DISTINCT a.id, a.artist, a.title, a.file_path, a.created_at
                    FROM artworks a
                    JOIN tags t ON a.id = t.artwork_id
                    WHERE a.artist LIKE ?
                      AND (t.tag_value LIKE ? OR (t.tag_type || ':' || t.tag_value) LIKE ?)
                    ORDER BY a.created_at DESC
                    """,
                    (f"%{artist}%", f"%{tag}%", f"%{tag}%"),
                ).fetchall()

            # Search via tag provided
            elif tag:
                rows = conn.execute(
                    """
                    SELECT DISTINCT a.id, a.artist, a.title, a.file_path, a.created_at
                    FROM artworks a
                    JOIN tags t ON a.id = t.artwork_id
                    WHERE t.tag_value LIKE ? OR (t.tag_type || ':' || t.tag_value) LIKE ?
                    ORDER BY a.created_at DESC
                    """,
                    (f"%{tag}%", f"%{tag}%"),
                ).fetchall()

            # Search via artist
            elif artist:
                rows = conn.execute(
                    """
                    SELECT id, artist, title, file_path, created_at
                    FROM artworks
                    WHERE artist LIKE ?
                    ORDER BY created_at DESC
                    """,
                    (f"%{artist}%",),
                ).fetchall()

            # Search all artworks
            else:
                rows = conn.execute(
                    """
                    SELECT id, artist, title, file_path, created_at
                    FROM artworks
                    ORDER BY created_at DESC
                    """
                ).fetchall()

            node_stats[node_id] = len(rows)

            # Deduplication and results aggregation
            for art_id, art_artist, title, file_path, created_at in rows:
                if art_id not in results:
                    tag_rows = conn.execute(
                        "SELECT tag_type, tag_value FROM tags WHERE artwork_id = ?",
                        (art_id,),
                    ).fetchall()
                    results[art_id] = {
                        "artwork_id": art_id,
                        "artist": art_artist,
                        "title": title,
                        "tags": [f"{t_type}:{t_val}" for t_type, t_val in tag_rows],
                        "created_at": created_at,
                        "found_on": [node_id],
                    }

                # Track every VM that holds a replica of this artwork
                elif node_id not in results[art_id]["found_on"]:
                    results[art_id]["found_on"].append(node_id)