#!/usr/bin/env python3
"""Increased users: grow a cluster of Docker nodes on this computer and watch how it copes.

Run it from your project folder (the one with the Dockerfile), with Docker Desktop running:

    python3 increased_users.py                       # cluster sizes 1, 2, 3, 5 with 20 users per node
    python3 increased_users.py --nodes 1,2,4,6 --users-per-node 30

It starts its own nodes on this computer (scale-node-1, scale-node-2, ...) on a private Docker network,
so it needs no Tailscale and doesn't touch your VMs. Each node is a container from your image
(built from this folder if it doesn't exist yet), listening on port 8000 inside the network and on
localhost:9101, 9102, ... for this script. The nodes find each other by gossip, starting from scale-node-1.

For each cluster size it measures:
  - growing:   how long a new node takes until every node lists it, and to receive the existing art
  - spreading: publish on one node -> how long until every node has it
  - users:     20 users per node at the same time, spread across the nodes: feed searches, then publishes,
               with requests per second and median / 95th-percentile response time,
               and how long until every node has every artwork published in that round
At the end it removes its containers and network (keep them with --keep).
Results are saved to increased_users_results_<time>.md and .json. Only the Python standard library is used.
"""
import argparse
import http.client
import json
import math
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

parser = argparse.ArgumentParser(description="Grow a local Docker cluster and measure it as users increase.")
parser.add_argument("--nodes", default="1,2,3,5", help="cluster sizes to test, increasing (default 1,2,3,5)")
parser.add_argument("--users-per-node", type=int, default=20, help="users per node at each size (default 20)")
parser.add_argument("--reads", type=int, default=10, help="feed searches per user (default 10)")
parser.add_argument("--writes", type=int, default=2, help="publishes per user (default 2)")
parser.add_argument("--image", default="pubsub-art-node", help="Docker image to run (default pubsub-art-node)")
parser.add_argument("--first-port", type=int, default=9101, help="localhost port of scale-node-1 (default 9101)")
parser.add_argument("--network", default="art-scale", help="Docker network for the nodes (default art-scale)")
parser.add_argument("--keep", action="store_true", help="leave the nodes running at the end")
ARGS = parser.parse_args()

SIZES = sorted({int(n) for n in ARGS.nodes.split(",") if n.strip()})
RUN = uuid.uuid4().hex[:6]
USER, PASSWORD = f"metrics-{RUN}", f"metrics-{RUN}-pw"
FEED = f"feed-{RUN}"
STAMP = datetime.now().strftime("%Y%m%d-%H%M%S")
PNG = (b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
       b"\x08\x06\x00\x00\x00\x1f\x15\xc4\x89\x00\x00\x00\nIDATx\x9cc\x00\x01"
       b"\x00\x00\x05\x00\x01\r\n-\xb4\x00\x00\x00\x00IEND\xaeB`\x82")
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
GROW, LOAD, STARTED = [], [], []     # results; names of containers this run started


#### printing

COLOR = sys.stdout.isatty()

def style(text, code):
    return f"\033[{code}m{text}\033[0m" if COLOR else text

def banner(title):
    print("\n" + style("=" * 68, "1") + "\n" + style(title, "1;36") + "\n" + style("=" * 68, "1"))

def step(text):
    print("\n" + style("> " + text, "1"))

def info(text):
    print("    " + text)

def good(text):
    print("  " + style("OK", "1;32") + "  " + text)

def bad(text):
    print("  " + style("!!", "1;31") + "  " + text)

def progress(text):
    if COLOR:
        print("\r    ... " + text.ljust(60), end="", flush=True)

def clear_progress():
    if COLOR:
        print("\r" + " " * 72 + "\r", end="", flush=True)

def secs(x):
    if x is None:
        return "-"
    return f"{x:.2f} s" if x < 1 else f"{x:.1f} s"

def millis(x):
    return "-" if x is None else f"{x:.0f} ms"


#### Docker

def docker(*args, show=False):
    """Runs a docker command. show=True lets its output go straight to the screen (for docker build)."""
    try:
        if show:
            return subprocess.run(["docker", *args])
        return subprocess.run(["docker", *args], capture_output=True, text=True, timeout=300)
    except FileNotFoundError:
        return None


#### talking to the nodes

def call_http(method, url, body=None, headers=None, timeout=60):
    req = urllib.request.Request(url, data=body, headers=headers or {}, method=method)
    try:
        with OPENER.open(req, timeout=timeout) as res:
            raw = res.read()
            return res.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read())
        except ValueError:
            return e.code, None
    except (OSError, ValueError, http.client.HTTPException):
        return None, None


class Node:
    def __init__(self, name, port):
        self.name, self.url, self.id, self.token = name, f"http://127.0.0.1:{port}", None, None

    def call(self, method, path, body=None, headers=None, auth=False, timeout=60):
        h = dict(headers or {})
        if auth and self.token:
            h["Authorization"] = "Bearer " + self.token
        return call_http(method, self.url + path, body, h, timeout)

    def healthy(self, timeout=2):
        status, body = self.call("GET", "/health", timeout=timeout)
        if status == 200 and body:
            self.id = body.get("node_id", self.id)
            return True
        return False


def log_in(node):
    form = urllib.parse.urlencode({"username": USER, "password": PASSWORD}).encode()
    hdr = {"Content-Type": "application/x-www-form-urlencoded"}
    status, body = node.call("POST", "/token", form, hdr)
    if status == 401:
        node.call("POST", "/register", json.dumps({"username": USER, "password": PASSWORD}).encode(),
                  {"Content-Type": "application/json"})
        status, body = node.call("POST", "/token", form, hdr)
    node.token = (body or {}).get("access_token") if status == 200 else None
    return node.token is not None


def publish(node, artist, title, tags="user:loadtest"):
    boundary = "----metrics" + uuid.uuid4().hex
    body = b""
    for key, value in (("artist", artist), ("title", title), ("tags", tags)):
        body += f'--{boundary}\r\nContent-Disposition: form-data; name="{key}"\r\n\r\n{value}\r\n'.encode()
    body += f'--{boundary}\r\nContent-Disposition: form-data; name="image"; filename="metrics.png"\r\nContent-Type: image/png\r\n\r\n'.encode()
    body += PNG + f"\r\n--{boundary}--\r\n".encode()
    status, res = node.call("POST", "/publish", body, {"Content-Type": f"multipart/form-data; boundary={boundary}"}, auth=True)
    return res.get("artwork_id") if status == 200 and res else None


def count_matching(node, text):
    status, body = node.call("GET", "/artworks?q=" + urllib.parse.quote(text), timeout=10)
    return len(body.get("artworks", [])) if status == 200 else None


def artwork_count(node):
    status, body = node.call("GET", "/artworks", timeout=10)
    return len(body.get("artworks", [])) if status == 200 else None


def alive_ids(node):
    status, body = node.call("GET", "/members", timeout=3)
    if status != 200:
        return None
    return {i.get("id") for i in body.get("peers", {}).values() if i.get("alive")}


def pct(values, p):
    if not values:
        return None
    values = sorted(values)
    return values[max(0, min(len(values) - 1, math.ceil(p / 100 * len(values)) - 1))]


def wait_until(check, timeout, label, interval=0.2, since=None):
    start = time.monotonic() if since is None else since
    begin = time.monotonic()
    while True:
        if check():
            clear_progress()
            return time.monotonic() - start
        if time.monotonic() - begin > timeout:
            clear_progress()
            return None
        progress(f"{label} ({time.monotonic() - start:.1f} s)")
        time.sleep(interval)


#### growing the cluster

def everyone_sees_everyone(cluster):
    for a in cluster:
        alive = alive_ids(a)
        if alive is None or any(b.id not in alive for b in cluster if b is not a):
            return False
    return True


def wait_for_sync(node, since, timeout=180):
    """A new node receives the art from the last hour. Done = its count stops changing for 4 s."""
    last_count, last_change, begin = None, time.monotonic(), time.monotonic()
    while time.monotonic() - begin < timeout:
        count = artwork_count(node)
        now = time.monotonic()
        if count != last_count:
            last_count, last_change = count, now
        elif now - last_change >= 4:
            break
        progress(f"{node.name} has {count} artworks so far")
        time.sleep(0.5)
    clear_progress()
    return last_change - since, last_count


def add_node(cluster):
    k = len(cluster) + 1
    name, port = f"scale-node-{k}", ARGS.first_port + k - 1
    cmd = ["run", "-d", "--name", name, "--network", ARGS.network, "-p", f"{port}:8000",
           "-e", f"NODE_ID={name}", "-e", f"NODE_ADDR={name}:8000"]
    if k > 1:
        cmd += ["-e", "SEED_PEERS=http://scale-node-1:8000"]
    step(f"Start {name} ({k} node{'s' if k > 1 else ''})")
    info("docker " + " ".join(cmd + [ARGS.image]))
    r = docker(*cmd, ARGS.image)
    if r is None or r.returncode != 0:
        bad("docker run failed: " + ((r.stderr or r.stdout).strip() if r else "docker not found"))
        return None
    started = time.monotonic()
    STARTED.append(name)
    node = Node(name, port)
    if wait_until(lambda: node.healthy(timeout=1), 90, f"waiting for {name} to start") is None:
        bad(f"{name} didn't answer on {node.url}. Its log:")
        print((docker("logs", "--tail", "20", name) or r).stdout)
        return None
    up_at = time.monotonic()
    log_in(node)
    cluster.append(node)
    good(f"{name} is up at {node.url}")
    if k == 1:
        made = sum(1 for j in range(5) if publish(node, f"feed-artist-{RUN}", f"{FEED}-{j}"))
        good(f"published {made} small artworks for the feed searches")
        return node
    seen = wait_until(lambda: everyone_sees_everyone(cluster), 90, "waiting until every node lists every other", since=started)
    if seen is None:
        bad("not every node lists every other as alive after 90 s")
    else:
        good(f"every node lists {name} (and each other) as alive, {secs(seen)} after docker run")
    sync_s, synced = wait_for_sync(node, since=up_at)
    good(f"{name} received the {synced} artworks already in the cluster, in {secs(sync_s)}")
    GROW.append({"nodes": k, "added": name, "seen_by_all_s": seen, "initial_sync_s": sync_s,
                 "synced_artworks": synced, "publish_to_all_s": None})
    return node


def measure_spread(cluster):
    """Publish on scale-node-1; seconds until every other node has it."""
    title = f"spread-{RUN}-{len(cluster)}"
    if publish(cluster[0], f"spread-{RUN}", title) is None:
        return None
    took = wait_until(lambda: all((count_matching(n, title) or 0) >= 1 for n in cluster[1:]), 60,
                      "waiting for every node to have it")
    return took


#### users

def load_test(cluster, users, kind):
    """`users` threads at once, user u on node u % len(cluster); each does --reads searches or --writes publishes."""
    per_user = ARGS.reads if kind == "read" else ARGS.writes
    path = "/artworks?q=" + urllib.parse.quote(FEED)
    start_together = threading.Barrier(users)

    def one_user(u):
        node = cluster[u % len(cluster)]
        start_together.wait()
        out = []
        for j in range(per_user):
            t0 = time.monotonic()
            if kind == "read":
                ok = node.call("GET", path)[0] == 200
            else:
                ok = publish(node, f"load-{RUN}", f"load-{RUN}-n{len(cluster)}-{u}-{j}") is not None
            out.append((ok, time.monotonic() - t0))
        return out

    start = time.monotonic()
    with ThreadPoolExecutor(max_workers=users) as pool:
        samples = [s for chunk in pool.map(one_user, range(users)) for s in chunk]
    wall = time.monotonic() - start
    times = [dt for ok, dt in samples if ok]
    return {"requests": len(samples), "ok": len(times), "errors": len(samples) - len(times),
            "req_per_s": round(len(times) / wall, 1) if wall else None,
            "p50_ms": round(pct(times, 50) * 1000) if times else None,
            "p95_ms": round(pct(times, 95) * 1000) if times else None}


#### results

def grow_lines():
    lines = [f"{'nodes':>5}  {'new node listed by all':>23}  {'initial sync':>24}  {'publish -> all nodes':>21}"]
    for g in GROW:
        sync = f"{g['synced_artworks']} artworks, {secs(g['initial_sync_s'])}" if g["initial_sync_s"] is not None else "-"
        lines.append(f"{g['nodes']:>5}  {secs(g['seen_by_all_s']):>23}  {sync:>24}  {secs(g['publish_to_all_s']):>21}")
    return lines


def load_lines():
    lines = [f"{'nodes':>5}{'users':>7}  {'searches/s':>10}{'p50':>8}{'p95':>8}  {'publishes/s':>11}{'p50':>8}{'p95':>8}"
             f"{'errors':>8}  {'on every node':>13}"]
    for r in LOAD:
        lines.append(f"{r['nodes']:>5}{r['users']:>7}  {r['read']['req_per_s']:>10}{millis(r['read']['p50_ms']):>8}"
                     f"{millis(r['read']['p95_ms']):>8}  {r['write']['req_per_s']:>11}{millis(r['write']['p50_ms']):>8}"
                     f"{millis(r['write']['p95_ms']):>8}{r['read']['errors'] + r['write']['errors']:>8}  {secs(r['in_sync_s']):>13}")
    return lines


def finish():
    banner("Increased users summary")
    if GROW:
        info("Growing the cluster")
        for line in grow_lines():
            info(line)
        print()
    if LOAD:
        info(f"Users ({ARGS.users_per_node} per node; each user: {ARGS.reads} feed searches, then {ARGS.writes} publishes)")
        for line in load_lines():
            info(line)
        info("'on every node' = time until every node had every artwork published in that round.")
    md = [f"# Increased users, run {RUN}", "",
          f"Local Docker nodes on one computer, {ARGS.users_per_node} users per node. "
          f"Each user ran {ARGS.reads} feed searches, then {ARGS.writes} publishes, all users at once.", ""]
    if GROW:
        md += ["## Growing the cluster", "", "| Nodes | New node listed by all | Initial sync | Publish -> all nodes |",
               "| --- | --- | --- | --- |"]
        for g in GROW:
            sync = f"{g['synced_artworks']} artworks in {secs(g['initial_sync_s'])}" if g["initial_sync_s"] is not None else "-"
            md.append(f"| {g['nodes']} | {secs(g['seen_by_all_s'])} | {sync} | {secs(g['publish_to_all_s'])} |")
        md.append("")
    if LOAD:
        md += ["## Users", "", "| Nodes | Users | Searches/s | Search p50 | Search p95 | Publishes/s | Publish p50 "
               "| Publish p95 | Errors | Publishes on every node |", "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |"]
        for r in LOAD:
            md.append(f"| {r['nodes']} | {r['users']} | {r['read']['req_per_s']} | {millis(r['read']['p50_ms'])} "
                      f"| {millis(r['read']['p95_ms'])} | {r['write']['req_per_s']} | {millis(r['write']['p50_ms'])} "
                      f"| {millis(r['write']['p95_ms'])} | {r['read']['errors'] + r['write']['errors']} | {secs(r['in_sync_s'])} |")
    with open(f"increased_users_results_{STAMP}.md", "w") as f:
        f.write("\n".join(md) + "\n")
    with open(f"increased_users_results_{STAMP}.json", "w") as f:
        json.dump({"run": RUN, "grow": GROW, "load": LOAD}, f, indent=2)
    print()
    info(f"Saved: increased_users_results_{STAMP}.md and .json")


def cleanup():
    if ARGS.keep:
        info(f"Left running (--keep): {', '.join(STARTED)}. Remove later with: docker rm -fv {' '.join(STARTED)}")
        return
    step("Removing this run's nodes and network")
    for name in STARTED:
        docker("rm", "-fv", name)
    docker("network", "rm", ARGS.network)
    good(f"removed {len(STARTED)} containers and the '{ARGS.network}' network")


def main():
    banner("Increased users: a growing local Docker cluster")
    info(f"Cluster sizes: {', '.join(map(str, SIZES))}.  Users per node: {ARGS.users_per_node}.  Image: {ARGS.image}")

    step("Getting ready")
    r = docker("info")
    if r is None or r.returncode != 0:
        bad("Docker isn't running here. Start Docker Desktop and try again.")
        return
    good("Docker is running")
    if docker("image", "inspect", ARGS.image).returncode != 0:
        if not os.path.exists("Dockerfile"):
            bad(f"No '{ARGS.image}' image and no Dockerfile in this folder. Run this from your project folder.")
            return
        info(f"No '{ARGS.image}' image yet, so building it from this folder:  docker build -t {ARGS.image} .")
        if docker("build", "-t", ARGS.image, ".", show=True).returncode != 0:
            bad("docker build failed")
            return
    good(f"image '{ARGS.image}' is ready")
    for k in range(1, max(SIZES) + 1):        # leftovers from an earlier run
        docker("rm", "-fv", f"scale-node-{k}")
    docker("network", "rm", ARGS.network)
    r = docker("network", "create", ARGS.network)
    if r.returncode != 0:
        bad("couldn't create the Docker network: " + r.stderr.strip())
        return
    good(f"created the '{ARGS.network}' Docker network")

    cluster = []
    try:
        for size in SIZES:
            while len(cluster) < size:
                if add_node(cluster) is None:
                    raise RuntimeError("a node didn't start")
            banner(f"{size} node{'s' if size > 1 else ''}, {ARGS.users_per_node * size} users")
            if size > 1:
                spread = measure_spread(cluster)
                if GROW and GROW[-1]["nodes"] == size:
                    GROW[-1]["publish_to_all_s"] = spread
                good(f"publish on scale-node-1 -> on all {size} nodes in {secs(spread)}")
            users = ARGS.users_per_node * size
            read = load_test(cluster, users, "read")
            good(f"{users} users, {read['requests']} feed searches: {read['req_per_s']}/s, "
                 f"p50 {millis(read['p50_ms'])}, p95 {millis(read['p95_ms'])}, {read['errors']} errors")
            write = load_test(cluster, users, "write")
            good(f"{users} users, {write['requests']} publishes: {write['req_per_s']}/s, "
                 f"p50 {millis(write['p50_ms'])}, p95 {millis(write['p95_ms'])}, {write['errors']} errors")
            prefix = f"load-{RUN}-n{size}-"
            in_sync = wait_until(lambda: all((count_matching(n, prefix) or 0) >= write["ok"] for n in cluster), 120,
                                 "waiting for every node to have every publish") if write["ok"] else None
            good(f"every node had all {write['ok']} publishes {secs(in_sync)} after the last one")
            LOAD.append({"nodes": size, "users": users, "read": read, "write": write, "in_sync_s": in_sync})
    except KeyboardInterrupt:
        clear_progress()
        print()
        info("Stopped with Ctrl+C.")
    except RuntimeError as e:
        bad(f"stopped early: {e}")
    finally:
        cleanup()
    finish()


if __name__ == "__main__":
    main()
