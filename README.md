# Distributed Pub/Sub Art Platform

A decentralized, fail-resilient pub/sub artwork archive built with **FastAPI**, **SQLite (WAL mode)**, **Docker**, and **Tailscale**. Nodes replicate artwork metadata, tags, and images across the cluster using a gossip protocol, support cluster-wide search and fault-tolerant notification delivery via mobile agents, and provide topological tag autocomplete as users publish new works.

## Key Features
* **Gossip Protocol:** Heartbeat-based failure detection (`/heartbeat`, `/members`) and pull-based anti-entropy replication (`/gossip`) for artwork metadata, tags, and Base64-encoded images.
* **Mobile Agents:** Whitelisted JSON-serialized agents (`QueryAgent` for cluster-wide search aggregation and `NotificationDispatchAgent` with peer-replicated checkpointing and crash recovery).
* **Authentication:** Self-hosted JWT authentication (`/register`, `/token`) using a shared `JWT_SECRET` across nodes. Visitors can browse artworks publicly; signed-in users can publish, follow artists/works, and view their notification inbox.
* **Topological Tag Suggestions:** Kahn's algorithm builds a co-occurrence DAG over existing tags (`franchise` → `author` → `character` → `style` → `user`) to suggest relevant tags as users type.
* **Client-Side Failover UI:** Automatically switches to healthy peer nodes if the active node goes offline.

---

## Prerequisites
* **Docker** and **Docker Compose** (for running containerized nodes)
* **Python 3.11+** (recommended for local development and running `pytest`)
* **Tailscale** (required only for running nodes across separate VMs and laptops)

---

## 1. Installing Dependencies (Local Dev & Testing)

If you want to run `pytest` or develop locally outside of Docker, create a virtual environment and install the dependencies from `requirements.txt`:

```bash
python3.11 -m venv venv
source venv/bin/activate   # On Windows: venv\Scripts\activate
pip install -r requirements.txt
```

> **macOS (`zsh`) Note:** If you ever need to install `pwdlib[argon2]` manually, wrap it in quotes so `zsh` does not treat the brackets as wildcards:
> ```bash
> pip install "pwdlib[argon2]"
> ```

---

## 2. Running Locally (3-Node Docker Compose Cluster)

Start a 3-node cluster (`node1`, `node2`, `node3`) on your machine:

```bash
docker compose up -d --build
```

The nodes will be exposed on:
* **Node 1:** `http://localhost:8001`
* **Node 2:** `http://localhost:8002`
* **Node 3:** `http://localhost:8003`

Verify that all nodes are healthy and discovering each other:
```bash
curl http://localhost:8001/health
curl http://localhost:8001/members
```

To stop the local cluster and wipe all stored SQLite databases/images for a clean reset:
```bash
docker compose down -v
```

---

## 3. Running Across a Tailscale Network (VM + Laptop / Multi-Device)

Follow these steps to run a 2-node (or multi-node) cluster across a Proxmox/Linux VM and a laptop over Tailscale:

1. **Install & connect Tailscale:** Make sure Tailscale is installed on both the VM and the other device, and both are signed into the same tailnet.
2. **Install Docker & clone the repo:** Ensure Docker is installed on both machines and that you have cloned this repository (including the `Dockerfile`).
3. **Obtain numeric Tailscale IPv4 addresses** on both machines:
   ```bash
   tailscale ip -4
   ```
   *Use the numeric `100.x.y.z` IPv4 address (Docker containers on Linux VMs may not resolve `.ts.net` MagicDNS hostnames). Only fall back to MagicDNS addresses (e.g., `vm-node.tail1d2ce2.ts.net`) if numeric IPs do not work.*
4. **Start the node on the VM:**
   Open the terminal on the VM and run the following commands. Replace `<LAPTOP_TS>` with your laptop's numeric Tailscale IP and `<VM_TS>` with the VM's numeric Tailscale IP (`SEED_PEERS` accepts a comma-separated list if you have more than 2 nodes):
   ```bash
   docker build -t pubsub-art-node .
   docker rm -f art-node 2>/dev/null || true
   docker run -d --name art-node \
     -p 8000:8000 \
     -v $(pwd)/node_data:/data \
     -e NODE_ID=vm-node \
     -e NODE_ADDR="<VM_TS>:8000" \
     -e SEED_PEERS="http://<LAPTOP_TS>:8000" \
     pubsub-art-node
   ```
5. **Start the node on your laptop:**
   Run the same commands on your laptop terminal, using a distinct `NODE_ID` (e.g., `laptop-node`) and swapping `<VM_TS>` and `<LAPTOP_TS>`:
   ```bash
   docker build -t pubsub-art-node .
   docker rm -f art-node 2>/dev/null || true
   docker run -d --name art-node \
     -p 8000:8000 \
     -v $(pwd)/node_data:/data \
     -e NODE_ID=laptop-node \
     -e NODE_ADDR="<LAPTOP_TS>:8000" \
     -e SEED_PEERS="http://<VM_TS>:8000" \
     pubsub-art-node
   ```
   *(Alternatively, you can use the included `./deploy.sh <NODE_ID> "http://<PEER_TS>:8000"` helper script, which automates building, UFW firewall rules on Linux, and auto-detecting `NODE_ADDR`.)*
6. **Verify cross-node connectivity:**
   * From the **laptop** terminal:
     ```bash
     curl http://<VM_TS>:8000/health
     ```
   * From the **VM** terminal:
     ```bash
     curl http://<LAPTOP_TS>:8000/health
     ```
   * Check gossip membership on either node (peers should show `"alive": true`):
     ```bash
     curl http://localhost:8000/members
     ```

*(To share a custom JWT signing key across all nodes instead of the default dev secret, generate one with `python3 -c "import secrets; print(secrets.token_hex(32))"` and pass `-e JWT_SECRET="<your-key>"` to each container. The easiest way to do this is specific a JWT_SECRET=<your-key> in a .env file in the same directory as the docker-compose.yml. This will then work with the code pulled from this repository without any changes to other files.)*

---

## 4. Viewing & Using the Web Interface

Open the web UI in any browser:
* **Local Docker Compose:** `http://localhost:8001` (or `:8002`, `:8003`)
* **Tailscale Cluster:** `http://<LAPTOP_TS>:8000` or `http://<VM_TS>:8000`

### What You Can Do in the UI
* **Browse & Search (Public):** View all artworks and search by title, artist, or tag without signing in.
* **Register / Sign In:** Create an account or log in to unlock the **Publish Artwork**, **Subscriptions**, and **Notification Inbox** panels.
* **Publish with Tag Suggestions:** As you type comma-separated tags (e.g., `franchise:csm, author:fujimoto, sketch`), clickable topologically sorted tag suggestions appear below the input.
* **Switch Nodes:** Click the green/red **Cluster Nodes** pills at the top of the page to inspect different nodes or verify that newly published artworks and images have synced via gossip.

---

## 5. Running the Test Suite (`pytest`)

Make sure your virtual environment is active (`source venv/bin/activate`).

### Local Unit & Integration Tests (No Docker Required)
Runs FastAPI `TestClient` tests for auth, SQLite storage, topological tag sorting, pub/sub notifications, and gossip endpoints:
```bash
pytest tests/test_local.py tests/test_pubsub.py -v
```

### Live Multi-Node Cluster Tests (Local Docker Compose)
With `docker compose up -d` running, execute the full suite (defaults to `localhost:8001,8002,8003`):
```bash
pytest tests -v
```

### Live Multi-Node Cluster Tests (Tailscale VM + Laptop)
Run from either node, passing all active node addresses separated by commas in `CLUSTER_NODES`:
```bash
CLUSTER_NODES="http://<LAPTOP_TS>:8000,http://<VM_TS>:8000" pytest tests -v
```

> **Note:** Running `test_agents_cluster.py` uploads small 1×1 PNG test artworks to your live nodes. To clear them afterward, wipe `node_data/` (`rm -rf ./node_data/*`) and restart the container, or run `docker compose down -v` locally.

---

## 6. Simulating Node Crashes & Fault Tolerance

You can stop or abruptly kill a node to test gossip failure detection, UI automatic failover, and mobile agent checkpoint recovery.

### Locally (Docker Compose)
* **Graceful stop** (triggers shutdown hook and sends gossip `leave` message):
  ```bash
  docker compose stop node2
  ```
* **Abrupt crash** (simulates sudden power loss / VM crash without sending `leave`):
  ```bash
  docker compose kill node2
  ```
* **Bring the node back online:**
  ```bash
  docker compose start node2
  ```

### Across a VM / Remote Device (Tailscale)
Run on the target VM or laptop:
* **Graceful stop:**
  ```bash
  docker stop art-node
  ```
* **Abrupt crash:**
  ```bash
  docker kill art-node
  ```
* **Bring the node back online:**
  ```bash
  docker start art-node
  ```

### Observing Recovery
1. **Gossip Failure Detection:** Within a few heartbeat intervals (`HEARTBEAT_INTERVAL * MAX_MISSED`), `GET /members` on surviving nodes marks the crashed node as `"alive": false`.
2. **UI Failover:** Interacting with the web UI while its active node is down automatically switches requests to a healthy peer and displays a failover banner.
3. **Mobile Agent Recovery:** If a node crashes mid-dispatch during `POST /agent/dispatch?delay_per_item=2.0`, trigger recovery on a surviving peer to finish the remaining notifications without duplicates:
   ```bash
   curl -X POST "http://<SURVIVING_NODE>:8000/agent/recover?stale_seconds=5.0"
   ```
