#!/usr/bin/env python3
"""Crash test for the pub/sub art cluster. You crash and restart the node; the script times what happens.

    python3 crash_test.py               # you will crash node 2 (ubuntu-node, 100.83.74.0)
    python3 crash_test.py --crash 1     # crash node 1 (buntcake, 100.67.37.107) instead
    python3 crash_test.py --crash 3     # crash node 3 (Galit's MacBook, 100.126.129.90) instead

Run it from any machine that can reach all three nodes over Tailscale (Tailscale IPs). It tells you when
to run `docker kill art-node` and later `docker start art-node` on the crashed node's computer, and waits
for you (up to 10 minutes each time). At the end it offers an optional clean-shutdown test (docker stop).

Measures: publish -> notification between the nodes before the crash, how fast both other nodes notice the
crash, that the two remaining nodes keep working and replicating to each other (and the search agent works
with a node down), and how fast the restarted node rejoins and catches up.
Results are saved to crash_results_<time>.md and .json. Only the Python standard library is used.
"""
import argparse
import http.client
import json
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime

parser = argparse.ArgumentParser(description="Crash test for the pub/sub art cluster.")
parser.add_argument("--node1", default="http://100.67.37.107:8000",
                    help="node 1's address")
parser.add_argument("--node2", default="http://100.83.74.0:8000",
                    help="node 2's address")
parser.add_argument("--node3", default="http://100.126.129.90:8000",
                    help="node 3's address")
parser.add_argument("--crash", choices=["1", "2", "3"], default="2", help="which node you will crash (default 2)")
parser.add_argument("--trials", type=int, default=3, help="publish -> notification runs each way (default 3)")
parser.add_argument("--while-down", type=int, default=20, help="artworks to publish while the node is down (default 20)")
ARGS = parser.parse_args()

RUN = uuid.uuid4().hex[:6]                       # every name this run creates includes it
USER, PASSWORD = f"metrics-{RUN}", f"metrics-{RUN}-pw"
STAMP = datetime.now().strftime("%Y%m%d-%H%M%S")
PNG = (b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
       b"\x08\x06\x00\x00\x00\x1f\x15\xc4\x89\x00\x00\x00\nIDATx\x9cc\x00\x01"
       b"\x00\x00\x05\x00\x01\r\n-\xb4\x00\x00\x00\x00IEND\xaeB`\x82")
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))   # talk to the nodes directly
RESULTS = {"run": RUN, "started": datetime.now().isoformat(timespec="seconds"), "notify": [], "search": []}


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

def action(text):
    print("\n  " + style(">>> NOW, " + text, "1;33"))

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

def spread_text(values):
    values = [v for v in values if v is not None]
    if not values:
        return "-"
    if len(values) == 1:
        return secs(values[0])
    return f"median {secs(statistics.median(values))} ({secs(min(values))} to {secs(max(values))}, {len(values)} runs)"


#### talking to the nodes

def call_http(method, url, body=None, headers=None, timeout=30):
    """Returns (status, json body); (None, None) if nothing answered."""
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
    def __init__(self, label, url):
        self.label, self.url, self.id, self.token = label, url.rstrip("/"), None, None

    def name(self):
        return self.id or self.label

    def host(self):
        return urllib.parse.urlparse(self.url).hostname

    def call(self, method, path, body=None, headers=None, auth=False, timeout=30):
        h = dict(headers or {})
        if auth and self.token:
            h["Authorization"] = "Bearer " + self.token
        return call_http(method, self.url + path, body, h, timeout)

    def get(self, path, auth=False, timeout=30):
        return self.call("GET", path, auth=auth, timeout=timeout)

    def post_json(self, path, payload, auth=False):
        return self.call("POST", path, json.dumps(payload).encode(), {"Content-Type": "application/json"}, auth)

    def healthy(self, timeout=2):
        status, body = self.get("/health", timeout=timeout)
        if status == 200 and body:
            self.id = body.get("node_id", self.id)
            return True
        return False


NODE1, NODE2, NODE3 = Node("node1", ARGS.node1), Node("node2", ARGS.node2), Node("node3", ARGS.node3)
MAIN = [NODE1, NODE2, NODE3]
VICTIM = MAIN[int(ARGS.crash) - 1]
SURVIVORS = [n for n in MAIN if n is not VICTIM]
SURVIVOR = SURVIVORS[0]          # the survivor the "keeps working" checks and the search run on


def log_in(node):
    """Log in as this run's account, creating it on that node first (accounts are per node)."""
    form = urllib.parse.urlencode({"username": USER, "password": PASSWORD}).encode()
    hdr = {"Content-Type": "application/x-www-form-urlencoded"}
    status, body = node.call("POST", "/token", form, hdr)
    if status == 401:
        node.post_json("/register", {"username": USER, "password": PASSWORD})
        status, body = node.call("POST", "/token", form, hdr)
    node.token = (body or {}).get("access_token") if status == 200 else None
    return node.token is not None


def publish(node, artist, title, tags="user:metrics"):
    """POST /publish with a tiny image. Returns the artwork id, or None."""
    boundary = "----metrics" + uuid.uuid4().hex
    body = b""
    for key, value in (("artist", artist), ("title", title), ("tags", tags)):
        body += f'--{boundary}\r\nContent-Disposition: form-data; name="{key}"\r\n\r\n{value}\r\n'.encode()
    body += f'--{boundary}\r\nContent-Disposition: form-data; name="image"; filename="metrics.png"\r\nContent-Type: image/png\r\n\r\n'.encode()
    body += PNG + f"\r\n--{boundary}--\r\n".encode()
    status, res = node.call("POST", "/publish", body, {"Content-Type": f"multipart/form-data; boundary={boundary}"}, auth=True)
    return res.get("artwork_id") if status == 200 and res else None


def follow(node, subscriber, artist):
    status, _ = node.post_json("/subscribe", {"subscriber_id": subscriber, "target_type": "artist",
                                              "target_value": artist, "action": "follow"}, auth=True)
    return status == 200


def has_notification(node, subscriber, art_id):
    status, body = node.get(f"/notifications/{urllib.parse.quote(subscriber)}", auth=True, timeout=5)
    return status == 200 and any(n.get("artwork_id") == art_id for n in body.get("notifications", []))


def has_artwork(node, title):
    status, body = node.get("/artworks?q=" + urllib.parse.quote(title), timeout=5)
    return status == 200 and any(a.get("title") == title for a in body.get("artworks", []))


def view_of(watcher, other_id):
    """True / False = watcher lists other_id as alive / dead. None = not listed, or no answer."""
    status, body = watcher.get("/members", timeout=3)
    if status != 200:
        return None
    entries = [i for i in body.get("peers", {}).values() if i.get("id") == other_id]
    return any(e.get("alive") for e in entries) if entries else None


def wait_until(check, timeout, label, interval=0.1, since=None):
    """Seconds from `since` (default now) until check() is true; None after `timeout` seconds."""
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


def wait_for_all(checks, timeout, label, interval=0.2, since=None):
    """checks = {name: fn}. Returns {name: seconds from `since` (default now) until fn() was first true}.
    Names missing from the result didn't happen within `timeout` seconds."""
    start = time.monotonic() if since is None else since
    begin = time.monotonic()
    found = {}
    while time.monotonic() - begin <= timeout:
        for name, fn in checks.items():
            if name not in found and fn():
                found[name] = time.monotonic() - start
        if len(found) == len(checks):
            break
        progress(f"{label} ({time.monotonic() - start:.1f} s)")
        time.sleep(interval)
    clear_progress()
    return found


#### the steps

def check():
    step("1. All three nodes are up and list each other as alive")
    for node in MAIN:
        if node.healthy(timeout=5):
            good(f"{node.label} is {node.id} at {node.url}")
        else:
            bad(f"{node.label} at {node.url} isn't answering /health. Start its container, then run this again.")
            return False
    for a in MAIN:
        others = [b for b in MAIN if b is not a]
        for b in others:
            if wait_until(lambda a=a, b=b: view_of(a, b.id) is True, 20, f"waiting for {a.name()}") is None:
                bad(f"{a.name()} doesn't list {b.name()} as alive. Check NODE_ADDR and SEED_PEERS on both computers.")
                return False
        good(f"{a.name()} lists {' and '.join(b.name() for b in others)} as alive")
    main_ids = {node.id for node in MAIN}
    restart_tip = False
    for node in MAIN:
        status, body = node.get("/members", timeout=5)
        peers = (body or {}).get("peers", {})
        extra = sorted(addr for addr, i in peers.items() if i.get("id") not in main_ids)
        if extra:
            bad(f"{node.name()} also lists {', '.join(extra)}, which isn't one of the three nodes. That slows crash detection.")
            restart_tip = True
        ids = [i.get("id") for i in peers.values() if i.get("id") in main_ids]
        twice = sorted({x for x in ids if ids.count(x) > 1})
        if twice:
            bad(f"{node.name()} lists {', '.join(twice)} under two addresses (an IP and a name?). "
                "Use the same Tailscale IPs in NODE_ADDR and SEED_PEERS on all three computers.")
            restart_tip = True
    if restart_tip:
        info("For clean numbers: run  docker stop art-node  on all three computers, then  docker start art-node  on all three,")
        info("then start this script again. (Restarting one at a time lets the others hand the old entries straight back.)")
    for node in MAIN:
        if not log_in(node):
            bad(f"couldn't log in on {node.name()}")
            return False
    good(f"logged in on all three nodes as '{USER}' (a new account on each, since accounts are per node)")
    return True


def before():
    step("2. Before the crash: publish on one node -> notification on each of the other two")
    for sender in MAIN:
        receivers = [n for n in MAIN if n is not sender]
        for t in range(1, ARGS.trials + 1):
            artist = f"artist-{RUN}-{sender.label}-{t}"
            fans = {r.name(): (r, f"fan-{RUN}-{r.label}-from-{sender.label}-{t}") for r in receivers}
            followed = all([follow(r, fan, artist) for r, fan in fans.values()])
            art = publish(sender, artist, f"notify-{RUN}-{sender.label}-{t}") if followed else None
            if art is None:
                bad(f"couldn't follow on {' and '.join(fans)} or publish on {sender.name()}")
                continue
            found = wait_for_all({name: (lambda r=r, fan=fan: has_notification(r, fan, art))
                                  for name, (r, fan) in fans.items()}, 30, "waiting for the inboxes")
            for name in fans:
                RESULTS["notify"].append({"from": sender.name(), "to": name, "seconds": found.get(name)})
            (good if len(found) == len(fans) else bad)(
                f"{sender.name()} published, run {t}: notified on "
                + ", ".join(f"{name} in {secs(found[name])}" if name in found else f"{name}: nothing after 30 s" for name in fans))
    info("A new artwork goes out on the next heartbeat (every 2 s), so expect anywhere from about 0 to 2 s.")


def crash():
    step(f"3. Crash {VICTIM.name()}")
    RESULTS["catch_up_artist"] = f"catchup-{RUN}"
    follow(VICTIM, f"fan-{RUN}-catchup", RESULTS["catch_up_artist"])
    info(f"(A follower on {VICTIM.name()} now follows '{RESULTS['catch_up_artist']}'; we check its inbox after the restart.)")
    action(f"on the computer running {VICTIM.name()} ({VICTIM.host()}), run:   docker kill art-node")
    info("Waiting for it to stop answering (up to 10 minutes)...")
    if wait_until(lambda: not VICTIM.healthy(timeout=1), 600, f"waiting for {VICTIM.name()} to go down", interval=0.2) is None:
        bad(f"{VICTIM.name()} never stopped answering.")
        return False
    down_at = time.monotonic()
    good(f"{VICTIM.name()} stopped answering")
    found = wait_for_all({s.name(): (lambda s=s: view_of(s, VICTIM.id) is False) for s in SURVIVORS}, 90,
                         "waiting for the other nodes to notice", since=down_at)
    RESULTS["crash_detected_by"] = {s.name(): found.get(s.name()) for s in SURVIVORS}
    RESULTS["crash_detected_s"] = max(found.values()) if len(found) == len(SURVIVORS) else None
    for s in SURVIVORS:
        if s.name() in found:
            good(f"{s.name()} marked {VICTIM.name()} dead {secs(found[s.name()])} after it stopped answering")
        else:
            bad(f"{s.name()} didn't mark {VICTIM.name()} dead within 90 s")
    if len(found) < len(SURVIVORS) and VICTIM.healthy():
        info("It's answering again. Is the container set to restart by itself (--restart)?")
    info("Expected: 3 missed heartbeats, 2 s apart, so up to about 6 s.")
    return True


def while_down():
    step(f"4. While {VICTIM.name()} is down, {' and '.join(s.name() for s in SURVIVORS)} keep working")
    artist, fan = f"local-{RUN}", f"fan-{RUN}-local"
    art = publish(SURVIVOR, artist, f"local-{RUN}") if follow(SURVIVOR, fan, artist) else None
    ok = art is not None and wait_until(lambda: has_notification(SURVIVOR, fan, art), 10, "checking the inbox") is not None
    RESULTS["survivor_serves"] = ok
    (good if ok else bad)(f"{SURVIVOR.name()} {'still takes' if ok else 'could not take'} a follow, a publish and a notification on its own")

    a, b = SURVIVORS
    artist, fan = f"pair-{RUN}", f"fan-{RUN}-pair"
    art = publish(a, artist, f"pair-{RUN}") if follow(b, fan, artist) else None
    took = wait_until(lambda: has_notification(b, fan, art), 30, f"waiting for {b.name()}'s inbox") if art else None
    RESULTS["survivors_replicate_s"] = took
    (good if took is not None else bad)(f"the two remaining nodes still replicate: publish on {a.name()} -> notification on {b.name()} "
                                        + (f"in {secs(took)}" if took is not None else "didn't arrive within 30 s"))

    t0 = time.monotonic()
    status, body = SURVIVOR.get("/agent/query?q=" + urllib.parse.quote(f"notify-{RUN}"), timeout=60)
    took = time.monotonic() - t0
    if status == 200:
        visited, skipped = body.get("visited", []), [s.get("url") for s in body.get("skipped_nodes", [])]
        RESULTS["search"].append({"seconds": took, "visited": visited, "skipped": skipped, "results": body.get("total_results")})
        good(f"cluster search from {SURVIVOR.name()}: {secs(took)}, visited {', '.join(visited)}, "
             f"{body.get('total_results')} results" + (f", skipped the dead node {', '.join(skipped)}" if skipped else
                                                       " (the dead node wasn't on its route: gossip had marked it dead)"))
    else:
        bad(f"cluster search returned {status}")

    made = sum(1 for k in range(ARGS.while_down) if publish(SURVIVOR, f"missed-{RUN}", f"missed-{RUN}-{k}"))
    RESULTS["catch_up_title"] = f"catchup-{RUN}"
    RESULTS["catch_up_art"] = publish(SURVIVOR, RESULTS["catch_up_artist"], RESULTS["catch_up_title"])
    RESULTS["missed"] = made + (1 if RESULTS["catch_up_art"] else 0)
    good(f"published {RESULTS['missed']} artworks on {SURVIVOR.name()} while {VICTIM.name()} is down (the catch-up marker last)")


def restart():
    step(f"5. Restart {VICTIM.name()}")
    action(f"on the computer running {VICTIM.name()} ({VICTIM.host()}), run:   docker start art-node")
    info("Waiting for it to come back (up to 10 minutes)...")
    if wait_until(lambda: VICTIM.healthy(timeout=1), 600, f"waiting for {VICTIM.name()}", interval=0.25) is None:
        bad(f"{VICTIM.name()} didn't come back.")
        return
    up_at = time.monotonic()
    good(f"{VICTIM.name()} is answering again")
    checks = {s.name(): (lambda s=s: view_of(s, VICTIM.id) is True) for s in SURVIVORS}
    if RESULTS.get("catch_up_art"):
        checks["catch_up"] = lambda: has_artwork(VICTIM, RESULTS["catch_up_title"])
    found = wait_for_all(checks, 180, "waiting for it to rejoin and catch up", since=up_at)
    rejoined = [found.get(s.name()) for s in SURVIVORS]
    RESULTS["rejoin_by"] = {s.name(): found.get(s.name()) for s in SURVIVORS}
    RESULTS["rejoin_s"] = max(rejoined) if None not in rejoined else None
    RESULTS["catch_up_s"] = found.get("catch_up")
    for s in SURVIVORS:
        if found.get(s.name()) is None:
            bad(f"{s.name()} doesn't list {VICTIM.name()} as alive again")
        else:
            good(f"{s.name()} lists {VICTIM.name()} as alive again after {secs(found[s.name()])}")
    if "catch_up" in checks:
        if found.get("catch_up") is None:
            bad(f"{VICTIM.name()} didn't get the artworks it missed within 3 minutes")
        else:
            good(f"{VICTIM.name()} caught up on the {RESULTS['missed']} artworks it missed, {secs(found['catch_up'])} after coming back")

    status, _ = VICTIM.get("/users/me/", auth=True, timeout=5)
    info("Login token from before the restart: " + ("refused, as designed (a new key every start)" if status == 401 else f"status {status}"))
    if log_in(VICTIM):
        good(f"logged in on {VICTIM.name()} again; the account survived the restart")
        if RESULTS.get("catch_up_art"):
            got = wait_until(lambda: has_notification(VICTIM, f"fan-{RUN}-catchup", RESULTS["catch_up_art"]), 15, "checking the inbox")
            RESULTS["catch_up_notified"] = got is not None
            (good if got is not None else bad)(f"the follower on {VICTIM.name()} "
                                               + ("got" if got is not None else "did not get") + " the notification it missed")


def clean_stop():
    try:
        answer = input(style("\nAlso measure a clean shutdown (docker stop)? Type yes, or press Enter to finish: ", "1;33"))
    except EOFError:
        answer = ""
    if answer.strip().lower() != "yes":
        return
    step(f"6. Clean shutdown of {VICTIM.name()}")
    action(f"on the computer running {VICTIM.name()} ({VICTIM.host()}), run:   docker stop art-node")
    info("Waiting for it to shut down (up to 10 minutes)...")
    begin, down, marked = time.monotonic(), None, None
    while time.monotonic() - begin < 600 and (down is None or marked is None):
        if down is None and not VICTIM.healthy(timeout=1):
            down = time.monotonic()
        if marked is None and all(view_of(s, VICTIM.id) is False for s in SURVIVORS):
            marked = time.monotonic()
        if down is not None and marked is None and time.monotonic() - down > 30:
            break
        progress("waiting for the shutdown" if down is None else "waiting for the other nodes to notice")
        time.sleep(0.1)
    clear_progress()
    if down is None or marked is None:
        bad("the clean shutdown wasn't seen within the time limit")
    else:
        RESULTS["clean_stop_detected_s"] = max(0.0, marked - down)
        good(f"{' and '.join(s.name() for s in SURVIVORS)} marked it dead {secs(RESULTS['clean_stop_detected_s'])} after it stopped answering")
        info("A stopping node sends a 'leave' message, so nobody waits for missed heartbeats.")
    action(f"start it again on that computer ({VICTIM.host()}):   docker start art-node")
    if wait_until(lambda: VICTIM.healthy(timeout=1), 600, f"waiting for {VICTIM.name()}", interval=0.25) is not None:
        good(f"{VICTIM.name()} is back")


#### results

def summary_rows():
    rows = [("Publish -> notification on another node", spread_text([r["seconds"] for r in RESULTS["notify"]])),
            ("Crash detected by both other nodes (docker kill)", secs(RESULTS.get("crash_detected_s")))]
    if "survivor_serves" in RESULTS:
        rows.append(("Other nodes kept serving while one was down", "yes" if RESULTS["survivor_serves"] else "no"))
    if "survivors_replicate_s" in RESULTS:
        rows.append(("Remaining two nodes: publish -> notification", secs(RESULTS["survivors_replicate_s"])))
    for s in RESULTS["search"]:
        rows.append(("Cluster search with one node down", f"{secs(s['seconds'])}, visited {len(s['visited'])} node(s)"))
    if RESULTS.get("rejoin_s") is not None or "missed" in RESULTS:
        rows.append(("Restarted node listed alive again by both", secs(RESULTS.get("rejoin_s"))))
        rows.append(("Catch-up after restart", secs(RESULTS.get("catch_up_s"))
                     + (f" ({RESULTS['missed']} artworks missed)" if RESULTS.get("catch_up_s") is not None else "")))
    if "catch_up_notified" in RESULTS:
        rows.append(("Missed notification delivered after restart", "yes" if RESULTS["catch_up_notified"] else "no"))
    if "clean_stop_detected_s" in RESULTS:
        rows.append(("Clean shutdown detected (docker stop)", secs(RESULTS["clean_stop_detected_s"])))
    return rows


def finish():
    rows = summary_rows()
    banner("Crash test summary")
    width = max(len(label) for label, _ in rows)
    for label, value in rows:
        info(f"{label:<{width}}  {value}")
    md = [f"# Crash test, run {RUN}", "", f"Started {RESULTS['started']}. {VICTIM.name()} was crashed; "
          f"{' and '.join(s.name() for s in SURVIVORS)} kept running.", "", "| Metric | Result |", "| --- | --- |"]
    md += [f"| {label} | {value} |" for label, value in rows]
    with open(f"crash_results_{STAMP}.md", "w") as f:
        f.write("\n".join(md) + "\n")
    with open(f"crash_results_{STAMP}.json", "w") as f:
        json.dump(RESULTS, f, indent=2)
    print()
    info(f"Saved: crash_results_{STAMP}.md and .json")


def main():
    banner("Crash test")
    for node in MAIN:
        info(f"{node.label}: {node.url}")
    info(f"You will crash {VICTIM.label} ({VICTIM.url}). The script tells you when.")
    try:
        if check():
            before()
            if crash():
                while_down()
                restart()
                clean_stop()
    except KeyboardInterrupt:
        clear_progress()
        print()
        info("Stopped with Ctrl+C.")
    finish()


if __name__ == "__main__":
    main()
