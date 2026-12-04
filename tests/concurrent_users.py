#!/usr/bin/env python3
"""Concurrent users: how one node copes as more people use it at the same time.

    python3 concurrent_users.py                          # 1, 10, 50 and 100 users on node 1
    python3 concurrent_users.py --users 1,10,50,100,200  # pick your own levels
    python3 concurrent_users.py --node http://100.126.129.90:8000 \
        --others http://100.67.37.107:8000,http://100.83.74.0:8000

Run it from any machine that can reach the nodes over Tailscale (Tailscale IPs). For each level, that many
users act at the same time: first each runs --reads feed searches, then each runs --writes publishes. It
reports requests per second and the median (p50) and 95th-percentile (p95) response time. After each round
of publishes it times how long the other nodes take to receive all of them (replication under load).

Results are saved to concurrent_users_results_<time>.md and .json. Only the Python standard library is used.
"""
import argparse
import http.client
import json
import math
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

parser = argparse.ArgumentParser(description="Concurrent-users load test for one node of the pub/sub art cluster.")
parser.add_argument("--node", default="http://100.67.37.107:8000",
                    help="the node to load (default node 1)")
parser.add_argument("--others", default="http://100.83.74.0:8000,"
                                        "http://100.126.129.90:8000",
                    help="the other nodes, comma separated, to time replication of the publishes (use 'none' to skip)")
parser.add_argument("--users", default="1,10,50,100", help="user counts (default 1,10,50,100)")
parser.add_argument("--reads", type=int, default=10, help="feed searches per user (default 10)")
parser.add_argument("--writes", type=int, default=2, help="publishes per user (default 2)")
ARGS = parser.parse_args()

USERS = [int(u) for u in ARGS.users.split(",") if u.strip()]
RUN = uuid.uuid4().hex[:6]
USER, PASSWORD = f"metrics-{RUN}", f"metrics-{RUN}-pw"
FEED = f"feed-{RUN}"
STAMP = datetime.now().strftime("%Y%m%d-%H%M%S")
PNG = (b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
       b"\x08\x06\x00\x00\x00\x1f\x15\xc4\x89\x00\x00\x00\nIDATx\x9cc\x00\x01"
       b"\x00\x00\x05\x00\x01\r\n-\xb4\x00\x00\x00\x00IEND\xaeB`\x82")
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
ROWS = []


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
    def __init__(self, url):
        self.url, self.id, self.token = url.rstrip("/"), None, None

    def name(self):
        return self.id or self.url

    def call(self, method, path, body=None, headers=None, auth=False, timeout=60):
        h = dict(headers or {})
        if auth and self.token:
            h["Authorization"] = "Bearer " + self.token
        return call_http(method, self.url + path, body, h, timeout)

    def healthy(self, timeout=5):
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


def pct(values, p):
    if not values:
        return None
    values = sorted(values)
    return values[max(0, min(len(values) - 1, math.ceil(p / 100 * len(values)) - 1))]


#### the load test

def load_test(node, users, kind):
    """`users` threads at once; each does --reads feed searches or --writes publishes in a row."""
    per_user = ARGS.reads if kind == "read" else ARGS.writes
    path = "/artworks?q=" + urllib.parse.quote(FEED)
    start_together = threading.Barrier(users)

    def one_user(u):
        start_together.wait()
        out = []
        for j in range(per_user):
            t0 = time.monotonic()
            if kind == "read":
                ok = node.call("GET", path)[0] == 200
            else:
                ok = publish(node, f"load-{RUN}", f"load-{RUN}-u{users}-{u}-{j}") is not None
            out.append((ok, time.monotonic() - t0))
        return out

    start = time.monotonic()
    with ThreadPoolExecutor(max_workers=users) as pool:
        samples = [s for chunk in pool.map(one_user, range(users)) for s in chunk]
    wall = time.monotonic() - start
    times = [dt for ok, dt in samples if ok]
    return {"request": "feed search (GET)" if kind == "read" else "publish (POST)", "users": users,
            "requests": len(samples), "ok": len(times), "errors": len(samples) - len(times),
            "req_per_s": round(len(times) / wall, 1) if wall else None,
            "p50_ms": round(pct(times, 50) * 1000) if times else None,
            "p95_ms": round(pct(times, 95) * 1000) if times else None, "replicated_s": None}


HEADER = f"{'request':<20}{'users':>6}{'requests':>10}{'errors':>8}{'req/s':>8}{'p50':>9}{'p95':>9}{'on other nodes':>16}"

def row_text(r):
    rep = "" if r["request"].startswith("feed") else secs(r["replicated_s"])
    return (f"{r['request']:<20}{r['users']:>6}{r['requests']:>10}{r['errors']:>8}"
            f"{r['req_per_s'] if r['req_per_s'] is not None else '-':>8}{millis(r['p50_ms']):>9}{millis(r['p95_ms']):>9}{rep:>16}")


def finish(node, others):
    banner("Concurrent users summary")
    info(f"Node under load: {node.name()} ({node.url}).  Each user: {ARGS.reads} feed searches, then {ARGS.writes} publishes.")
    info(HEADER)
    for r in ROWS:
        info(row_text(r))
    if others:
        info(f"'on other nodes' = time until {' and '.join(o.name() for o in others)} had every artwork published in that round.")
    md = [f"# Concurrent users, run {RUN}", "", f"Node under load: {node.name()} ({node.url}). "
          f"Each user ran {ARGS.reads} feed searches, then {ARGS.writes} publishes, all users at the same time.", "",
          "| Request | Users | Requests | Errors | Req/s | p50 | p95 | Reached the other nodes |",
          "| --- | --- | --- | --- | --- | --- | --- | --- |"]
    for r in ROWS:
        rep = "" if r["request"].startswith("feed") else secs(r["replicated_s"])
        md.append(f"| {r['request']} | {r['users']} | {r['requests']} | {r['errors']} | {r['req_per_s']} "
                  f"| {millis(r['p50_ms'])} | {millis(r['p95_ms'])} | {rep} |")
    with open(f"concurrent_users_results_{STAMP}.md", "w") as f:
        f.write("\n".join(md) + "\n")
    with open(f"concurrent_users_results_{STAMP}.json", "w") as f:
        json.dump({"run": RUN, "node": node.url, "others": [o.url for o in others], "rows": ROWS}, f, indent=2)
    print()
    info(f"Saved: concurrent_users_results_{STAMP}.md and .json")


def main():
    banner("Concurrent users")
    node = Node(ARGS.node)
    others = [] if ARGS.others.lower() == "none" else [Node(u.strip()) for u in ARGS.others.split(",") if u.strip()]
    step("Getting ready")
    if not node.healthy():
        bad(f"{node.url} isn't answering /health.")
        return
    good(f"{node.id} is up at {node.url}")
    if not log_in(node):
        bad(f"couldn't log in on {node.id}")
        return
    good(f"logged in on {node.id} as '{USER}'")
    for other in list(others):
        if other.healthy():
            good(f"{other.id} is up; it will be checked for replication after each round of publishes")
        else:
            bad(f"{other.url} isn't answering, so it's left out of the replication timing")
            others.remove(other)
    made = sum(1 for k in range(5) if publish(node, f"feed-artist-{RUN}", f"{FEED}-{k}"))
    good(f"published {made} small artworks for the feed searches")

    step("Load test")
    info(HEADER)
    try:
        for users in USERS:
            for kind in ("read", "write"):
                r = load_test(node, users, kind)
                if kind == "write" and others and r["ok"]:
                    prefix, want, t0 = f"load-{RUN}-u{users}-", r["ok"], time.monotonic()
                    while time.monotonic() - t0 < 120:
                        if all((count_matching(o, prefix) or 0) >= want for o in others):
                            r["replicated_s"] = time.monotonic() - t0
                            break
                        progress(f"waiting for the other nodes to have all {want}")
                        time.sleep(0.2)
                    clear_progress()
                ROWS.append(r)
                info(row_text(r))
    except KeyboardInterrupt:
        clear_progress()
        print()
        info("Stopped with Ctrl+C.")
    finish(node, others)


if __name__ == "__main__":
    main()
