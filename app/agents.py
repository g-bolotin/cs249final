import uuid
from abc import ABC, abstractmethod
from typing import Any, Dict, List, Type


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