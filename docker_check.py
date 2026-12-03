import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

# Tests the app in app/ using your Dockerfile and docker-compose.yml exactly as they are.
#
#   python docker_check.py         build and start the cluster from docker-compose.yml, then run the checks
#   python docker_check.py down    stop the cluster and delete its data
#
# Works from the project root or from tests/ (it looks upward for docker-compose.yml).
#
# The cluster runs under its own name (docker compose -p art-check), so its data is kept apart from your
# normal 'docker compose up' cluster. Both use ports 8001-8003, so stop that one first: docker compose down
# Docker builds from the files saved on disk, so save main.py in your editor before running this.

# the project root: the first folder, starting from this script's folder and going up, that has docker-compose.yml
def find_project():
    folder = os.path.dirname(os.path.abspath(__file__))
    while True:
        if os.path.exists(os.path.join(folder, "docker-compose.yml")):
            return folder
        parent = os.path.dirname(folder)
        if parent == folder:
            print("Couldn't find docker-compose.yml in this folder or any folder above it.")
            sys.exit(1)
        folder = parent

PROJECT = find_project()
COMPOSE_FILE = os.path.join(PROJECT, "docker-compose.yml")
NAME = "art-check"
FAKE_PNG = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR"
RUN = uuid.uuid4().hex[:6] # artist and follower names are new every run
# Each node keeps its own accounts and its own token key, so the script makes the same account on every node
# and keeps one token per node (TOKENS[base url])
USER = os.getenv("CHECK_USER", "docker-check")
PASSWORD = os.getenv("CHECK_PASSWORD", "docker-check-pw")
TOKENS = {}
results = [] # (PASS / FAIL / SKIP, check, note)


#### docker compose

def compose(*args, show=True, capture=True):
    cmd = ["docker", "compose", "-f", COMPOSE_FILE, "-p", NAME, *args]
    if show:
        print("  $ " + " ".join(cmd))
    return subprocess.run(cmd, cwd=PROJECT, capture_output=capture, text=True)

# service name -> base url, using the ports from docker-compose.yml (node1 -> http://127.0.0.1:8001, ...)
# reads them from 'docker compose ps --format json' (older versions print one JSON list, newer ones one line per container)
def find_nodes():
    out = compose("ps", "--format", "json", show=False).stdout.strip()
    try:
        containers = json.loads(out)
        if isinstance(containers, dict):
            containers = [containers]
    except ValueError:
        containers = [json.loads(line) for line in out.splitlines() if line.strip().startswith("{")]

    nodes = {}
    for c in containers:
        for p in c.get("Publishers") or []:
            if p.get("TargetPort") == 8000 and p.get("PublishedPort"):
                nodes[c["Service"]] = f"http://127.0.0.1:{p['PublishedPort']}"

    # fallback: ask for each service's port one at a time
    if not nodes:
        for service in compose("config", "--services", show=False).stdout.split():
            port = compose("port", service, "8000", show=False).stdout.strip()
            if port:
                nodes[service] = "http://127.0.0.1:" + port.splitlines()[0].rsplit(":", 1)[1]

    if not nodes:
        print("\nCouldn't find the nodes' ports. This is what docker compose printed:")
        for args in (("ps", "--format", "json"), ("config", "--services"), ("port", "node1", "8000")):
            r = compose(*args)
            print(r.stdout.strip() or "(nothing)", r.stderr.strip())
        sys.exit(1)
    return dict(sorted(nodes.items()))


#### talking to the nodes

# returns (status code, json body); (None, None) if the node didn't answer
def send(request):
    try:
        with urllib.request.urlopen(request, timeout=5) as res:
            return res.status, json.loads(res.read())
    except urllib.error.HTTPError as e:
        return e.code, None
    except (OSError, ValueError):
        return None, None

# the "Authorization: Bearer ..." header for this node, if we've logged in there
def token_header(base):
    return {"Authorization": f"Bearer {TOKENS[base]}"} if base in TOKENS else {}

def get(base, path):
    return send(urllib.request.Request(base + path, headers=token_header(base)))

def post_json(base, path, payload):
    return send(urllib.request.Request(base + path, data=json.dumps(payload).encode(),
                                       headers={"Content-Type": "application/json", **token_header(base)}, method="POST"))

# /publish takes a form with an image, so build the multipart body by hand
def publish(base, artist, title, tags):
    boundary = "----artnode" + uuid.uuid4().hex
    body = b""
    for key, value in (("artist", artist), ("title", title), ("tags", tags)):
        body += f'--{boundary}\r\nContent-Disposition: form-data; name="{key}"\r\n\r\n{value}\r\n'.encode()
    body += f'--{boundary}\r\nContent-Disposition: form-data; name="image"; filename="sketch.png"\r\nContent-Type: image/png\r\n\r\n'.encode()
    body += FAKE_PNG + f"\r\n--{boundary}--\r\n".encode()

    status, res = send(urllib.request.Request(base + "/publish", data=body,
                                              headers={"Content-Type": f"multipart/form-data; boundary={boundary}", **token_header(base)}, method="POST"))
    if status != 200:
        return None, None
    return res["artwork_id"], res["notified_count"]

def follow(base, subscriber, artist, action="follow"):
    status, _ = post_json(base, "/subscribe", {"subscriber_id": subscriber, "target_type": "artist",
                                                "target_value": artist, "action": action})
    return status == 200

def notifications(base, subscriber, art_id):
    status, body = get(base, f"/notifications/{subscriber}")
    if status != 200:
        return []
    return [n for n in body["notifications"] if n["artwork_id"] == art_id]

def healthy(base):
    status, _ = get(base, "/health")
    return status == 200

# What one node thinks about another node id, from /members (None if it doesn't list it)
def view(base, other_id):
    status, body = get(base, "/members")
    if status != 200:
        return None
    for addr, info in body.get("peers", {}).items():
        if info.get("id") == other_id:
            return info
    return None


#### reporting

# returns how many seconds it took, or None if it never happened
def wait_until(check, seconds):
    start = time.time()
    while time.time() - start < seconds:
        if check():
            return round(time.time() - start, 1)
        time.sleep(0.25)
    return None

def record(ok, check, note=""):
    word = "SKIP" if ok is None else ("PASS" if ok else "FAIL")
    results.append((word, check, note))
    print(f"  {word}  {check}" + (f"  ({note})" if note else ""))


#### checks

# POST /register (JSON) -> status code
def register(base, username, password):
    status, _ = send(urllib.request.Request(base + "/register", data=json.dumps({"username": username, "password": password}).encode(),
                                            headers={"Content-Type": "application/json"}, method="POST"))
    return status

# POST /token (form) -> (status code, token or None)
def get_token(base, username, password):
    form = urllib.parse.urlencode({"username": username, "password": password}).encode()
    status, body = send(urllib.request.Request(base + "/token", data=form,
                                               headers={"Content-Type": "application/x-www-form-urlencoded"}, method="POST"))
    return status, (body or {}).get("access_token")

# log in on one node and keep the token for it (used again after a node restarts, since that gives it a new key)
def log_in(base):
    status, token = get_token(base, USER, PASSWORD)
    if token:
        TOKENS[base] = token
    return status

# Accounts (app/auth.py): make an account on every node, log in on every node
def check_login(nodes):
    names = list(nodes)
    first, last = nodes[names[0]], nodes[names[-1]]

    art_id, _ = publish(last, "nobody", "no_token", "user:x")
    record(art_id is None, f"{names[-1]}: publish without logging in is refused")

    for name, base in nodes.items():
        status = register(base, USER, PASSWORD)
        record(status == 200, f"{name}: create account '{USER}'", f"status {status}")
        status = log_in(base)
        record(status == 200, f"{name}: log in as '{USER}'", f"status {status}")

    status = register(first, USER, "something-else")
    record(status == 400, f"{names[0]}: same username twice is refused", f"status {status}")
    status, _ = get_token(first, USER, "wrong-password")
    record(status == 401, f"{names[0]}: wrong password is refused", f"status {status}")

    art_id, _ = publish(last, f"artist-{RUN}-login", "with_token", "user:x")
    record(art_id is not None, f"{names[-1]}: publish works after logging in")

    # a token only works on the node that gave it out, even for the same username
    if len(names) > 1 and first in TOKENS:
        status, _ = send(urllib.request.Request(last + "/users/me/", headers={"Authorization": f"Bearer {TOKENS[first]}"}))
        record(status == 401, f"{names[-1]}: refuses the token from {names[0]}", f"status {status}")

def check_health(nodes):
    ids = {}
    for name, base in nodes.items():
        status, body = get(base, "/health")
        ids[name] = body.get("node_id") if body else None
        note = f"node_id={ids[name]}, peers={body.get('peers')}" if body else f"status {status}"
        record(status == 200 and body.get("status") == "healthy", f"{name} /health", note)
    record(len(set(ids.values())) == len(ids), "every node has its own NODE_ID")
    return ids

# subscribe + publish + notification on the same node; returns (follower, artwork id) to check again after a restart
def check_on_its_own(name, base):
    artist, follower = f"artist-{RUN}-{name}", f"follower-{RUN}-{name}"
    subscribed = follow(base, follower, artist)
    art_id, notified_count = publish(base, artist, "local_test", "franchise:test,user:sketch")
    ok = subscribed and art_id is not None and notified_count == 1 and len(notifications(base, follower, art_id)) == 1
    record(ok, f"{name}: subscribe, publish, notification on the same node",
           f"notified_count={notified_count}")
    return follower, art_id

def check_endpoints(name, base):
    # unfollow
    artist, follower = f"artist-{RUN}-unfollow", f"follower-{RUN}-unfollow"
    follow(base, follower, artist)
    follow(base, follower, artist, action="unfollow")
    art_id, notified_count = publish(base, artist, "nobody_follows", "user:sketch")
    record(notified_count == 0 and notifications(base, follower, art_id) == [], f"{name}: unfollowed user is not notified")

    # bad input
    status, _ = post_json(base, "/subscribe", {"subscriber_id": "x", "target_type": "song", "target_value": "y", "action": "follow"})
    record(status == 400, f"{name}: /subscribe rejects target_type 'song'", f"status {status}")

    # /agent runs a registered agent (a QueryAgent with no other stops, so it only searches this node)
    status, body = post_json(base, "/agent", {"agent_class": "QueryAgent", "origin_node": "docker-check",
                                              "itinerary": [], "state": {"q": "nothing"}})
    record(status == 200 and (body or {}).get("status") == "completed", f"{name}: /agent runs a QueryAgent", f"status {status}")

    # /agent rejects agent classes that aren't registered
    status, _ = post_json(base, "/agent", {"agent_class": "MaliciousAgent", "origin_node": "docker-check", "itinerary": []})
    record(status == 400, f"{name}: /agent rejects an unregistered agent class", f"status {status}")

    # /gossip with a PUBLISH message, the format main.py's /gossip expects from another node
    artist, follower = f"artist-{RUN}-gossip", f"follower-{RUN}-gossip"
    follow(base, follower, artist)
    art_id = str(uuid.uuid4())
    msg = {"event_type": "PUBLISH", "artwork_id": art_id, "artist": artist, "title": "via_gossip", "timestamp": time.time()}
    first, _ = post_json(base, "/gossip", msg)
    record(first == 200 and len(notifications(base, follower, art_id)) == 1,
           f"{name}: /gossip PUBLISH message is stored and notifies a local follower")
    post_json(base, "/gossip", msg)
    count = len(notifications(base, follower, art_id))
    record(count == 1, f"{name}: same /gossip message twice gives one notification", f"{count} notification(s)")

def check_membership(nodes, ids):
    first = list(nodes)[0]
    status, _ = get(nodes[first], "/members")
    if status != 200:
        record(None, "gossip membership: nodes see each other alive", f"/members returns {status}")
        return False

    def everyone_alive():
        for name, base in nodes.items():
            for other, other_id in ids.items():
                if other != name:
                    info = view(base, other_id)
                    if info is None or info.get("alive") is not True:
                        return False
        return True
    took = wait_until(everyone_alive, 30)
    record(took is not None, "gossip membership: nodes see each other alive", f"{took}s" if took is not None else "waited 30s")
    return True

def check_between_nodes(nodes):
    names = list(nodes)
    sender, receivers = names[0], names[1:]
    artist = f"artist-{RUN}-spread"
    followers = {r: f"follower-{RUN}-{r}-remote" for r in receivers}
    for r in receivers:
        follow(nodes[r], followers[r], artist)

    art_id, _ = publish(nodes[sender], artist, "spread_test", "franchise:csm,user:sketch")
    took = wait_until(lambda: all(notifications(nodes[r], followers[r], art_id) for r in receivers), 20)
    for r in receivers:
        got = len(notifications(nodes[r], followers[r], art_id)) > 0
        record(got, f"publish on {sender} -> follower on {r} notified",
               f"{took}s" if got and took is not None else ("" if got else "waited 20s"))

def check_crash(nodes, ids, saved, has_members):
    names = list(nodes)
    victim, watcher = names[1], names[0]
    others = [n for n in names if n != victim]
    artist, follower = f"artist-{RUN}-crash", f"follower-{RUN}-crash"
    follow(nodes[victim], follower, artist) # saved in its volume before the crash

    print()
    compose("kill", victim) # README step 6: simulate a crash

    for n in others:
        record(healthy(nodes[n]), f"{n} still answers while {victim} is down")
    local_artist, local_follower = f"artist-{RUN}-during", f"follower-{RUN}-during"
    follow(nodes[watcher], local_follower, local_artist)
    art_local, count = publish(nodes[watcher], local_artist, "during_crash", "user:sketch")
    record(count == 1, f"{watcher} can still publish and notify while {victim} is down")

    if has_members:
        took = wait_until(lambda: (view(nodes[watcher], ids[victim]) or {}).get("alive") is False, 30)
        record(took is not None, f"{watcher} marks {victim} dead", f"{took}s" if took is not None else "waited 30s")
    else:
        record(None, f"{watcher} marks {victim} dead", "no /members endpoint")

    art_id, _ = publish(nodes[watcher], artist, "while_it_was_down", "user:sketch")

    compose("start", victim)
    if wait_until(lambda: healthy(nodes[victim]), 60) is None:
        record(False, f"{victim} comes back after docker compose start", "no /health after 60s")
        return
    record(True, f"{victim} comes back after docker compose start")

    status, _ = get(nodes[victim], "/users/me/")
    record(status == 401, f"{victim}: token from before the restart is refused (new key)", f"status {status}")
    status = log_in(nodes[victim])
    record(status == 200, f"{victim}: account survived the restart, log in again works", f"status {status}")

    old_follower, old_art = saved[victim]
    record(len(notifications(nodes[victim], old_follower, old_art)) == 1,
           f"{victim}'s data survived the restart (docker volume)")

    took = wait_until(lambda: notifications(nodes[victim], follower, art_id), 30)
    record(took is not None, f"{victim} catches up on the artwork published while it was down",
           f"{took}s after restart" if took is not None else "waited 30s")

def check_graceful_stop(nodes, ids, has_members):
    names = list(nodes)
    victim, watcher = names[-1], names[0]

    print()
    compose("stop", victim) # README step 6: graceful stop

    record(healthy(nodes[watcher]), f"{watcher} still answers after {victim} is stopped")
    if has_members:
        took = wait_until(lambda: (view(nodes[watcher], ids[victim]) or {}).get("alive") is False, 15)
        record(took is not None, f"{watcher} marks {victim} dead after it stops", f"{took}s" if took is not None else "waited 15s")
    else:
        record(None, f"{watcher} marks {victim} dead after it stops", "no /members endpoint")

    compose("start", victim)
    took = wait_until(lambda: healthy(nodes[victim]), 60)
    record(took is not None, f"{victim} comes back after docker compose start")
    log_in(nodes[victim]) # restarted node has a new key


#### main

def main():
    if len(sys.argv) > 1 and sys.argv[1] == "down":
        compose("down", "-v")
        print("Stopped the art-check cluster and deleted its data.")
        return

    if subprocess.run(["docker", "info"], capture_output=True).returncode != 0:
        print("Docker isn't running. Start Docker Desktop (on Ubuntu: sudo systemctl start docker) and try again.")
        sys.exit(1)

    print("1. Building and starting the cluster from docker-compose.yml")
    compose("down", "-v", show=False) # start fresh
    if compose("up", "-d", "--build", capture=False).returncode != 0:
        print("\n'docker compose up' failed. If it says a port is already allocated, stop your other cluster: docker compose down")
        sys.exit(1)

    nodes = find_nodes()
    for name, base in nodes.items():
        if wait_until(lambda: healthy(base), 60) is None:
            print(f"{name} didn't answer /health after 60s. Its log:")
            print(compose("logs", "--tail", "30", name, show=False).stdout)
            sys.exit(1)
    print("  nodes: " + ", ".join(f"{n} -> {b}" for n, b in nodes.items()))

    print("\n2. Each node")
    check_login(nodes)
    ids = check_health(nodes)
    saved = {name: check_on_its_own(name, base) for name, base in nodes.items()}
    first = list(nodes)[0]
    check_endpoints(first, nodes[first])

    print("\n3. Between nodes")
    has_members = check_membership(nodes, ids)
    if len(nodes) > 1:
        check_between_nodes(nodes)

        print("\n4. One node down")
        check_crash(nodes, ids, saved, has_members)
        check_graceful_stop(nodes, ids, has_members)

    passed = sum(1 for r in results if r[0] == "PASS")
    failed = sum(1 for r in results if r[0] == "FAIL")
    skipped = sum(1 for r in results if r[0] == "SKIP")
    print(f"\nSummary: {passed} passed, {failed} failed, {skipped} skipped")

    with open(os.path.join(PROJECT, "app", "main.py")) as f:
        uses_gossip = "gossip_protocol" in f.read()
    print(f"Docker built from: {os.path.join(PROJECT, 'app')}")
    print(f"main.py on disk imports gossip_protocol: {'yes' if uses_gossip else 'no'}")

    print("\nThe cluster is still running (" + ", ".join(b + "/docs" for b in nodes.values()) + ")")
    print(f"  logs:      docker compose -f {COMPOSE_FILE} -p art-check logs node1")
    print("  clean up:  python docker_check.py down")
    sys.exit(1 if failed else 0)

if __name__ == "__main__":
    main()
