#!/usr/bin/env bash
set -e

# Usage: ./deploy.sh <NODE_ID> "<PEER_1_URL>,<PEER_2_URL>" [OPTIONAL_NODE_ADDR]
# Example: ./deploy.sh art-node-1 "http://100.x.y.2:8000,http://100.x.y.3:8000"
# Example (MagicDNS): ./deploy.sh art-node-1 "http://art-node-2.tail1d2ce2.ts.net:8000" "art-node-1.tail1d2ce2.ts.net:8000"

NODE_ID="${1:-$(hostname -s)}"
SEED_PEERS="${2:-}"
NODE_ADDR="${3:-}"
IMAGE_NAME="pubsub-art-node:latest"
DATA_DIR="$(pwd)/node_data"

# 1. Check Docker
if ! command -v docker >/dev/null 2>&1; then
  echo "Docker not found."
  if [[ "$(uname)" == "Linux" ]]; then
    echo "Installing Docker Engine..."
    curl -fsSL https://get.docker.com | sudo sh
    sudo usermod -aG docker "$USER"
    echo "Docker installed. Please log out and back in (or run 'newgrp docker'), then re-run this script."
    exit 1
  else
    echo "Please install and start Docker Desktop, then re-run this script."
    exit 1
  fi
fi

# 2. Check Tailscale & auto-populate NODE_ADDR if not explicitly provided
if command -v tailscale >/dev/null 2>&1; then
  MY_TS_IP=$(tailscale ip -4 2>/dev/null | head -n 1 || true)
  if [[ -z "$MY_TS_IP" ]]; then
    echo "Tailscale is installed but not logged in. Run: sudo tailscale up --hostname=$NODE_ID"
    exit 1
  fi
  echo "Detected Tailscale IP: $MY_TS_IP"
  if [[ -z "$NODE_ADDR" ]]; then
    NODE_ADDR="${MY_TS_IP}:8000"
  fi
else
  echo "Warning: Tailscale CLI not found in PATH."
  if [[ -z "$NODE_ADDR" ]]; then
    echo "Error: Pass NODE_ADDR as the 3rd argument (e.g., '<TAILSCALE_IP>:8000')."
    exit 1
  fi
fi

# 3. Open UFW firewall port 8000 on Tailscale interface (Linux VMs only)
if [[ "$(uname)" == "Linux" ]] && command -v ufw >/dev/null 2>&1; then
  if sudo ufw status | grep -q "Status: active"; then
    sudo ufw allow in on tailscale0 to any port 8000 proto tcp >/dev/null
    echo "Confirmed UFW allows TCP 8000 on tailscale0."
  fi
fi

# 4. Build image locally & prepare persistent SQLite volume
mkdir -p "$DATA_DIR"
echo "Building $IMAGE_NAME..."
docker build -t "$IMAGE_NAME" .

# 5. Restart the node container with NODE_ADDR set
docker rm -f art-node >/dev/null 2>&1 || true
docker run -d \
  --name art-node \
  --restart unless-stopped \
  -p 8000:8000 \
  -v "$DATA_DIR:/data" \
  -e NODE_ID="$NODE_ID" \
  -e NODE_ADDR="$NODE_ADDR" \
  -e SEED_PEERS="$SEED_PEERS" \
  "$IMAGE_NAME"

# 6. Verify startup
sleep 2
echo "Checking local health endpoint..."
curl -s http://localhost:8000/health && echo ""
echo "Node '$NODE_ID' is live at $NODE_ADDR."