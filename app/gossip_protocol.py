import json
import os
import random
import sqlite3
import threading
import time
import urllib.request
from app.db import get_connection
import base64

infect_spread = int(os.getenv("INFECT_SPREAD", "2")) # how many random nodes get pinged 
t = int(os.getenv("HEARTBEAT_INTERVAL", "2")) # time between heartbeats
max_missed = int(os.getenv("MAX_MISSED", "3")) # how many heartbeats can be missed before a node is considered dead
ttl = int(os.getenv("TTL", "86400")) # how long artwork stays around in seconds

def add_port(ip):
    ip = ip.strip().removeprefix("http://").rstrip("/")
    if ":" in ip: 
        return ip
    else:  
        return ip + ":8000"

class Gossip:
    def __init__(self, id, ip, peer_seeds):
        self.id = id
        self.ip = add_port(ip) if ip else None # NODE_ADDR is needed when a node is joining through another seed 
        self.peer_seeds = peer_seeds

        self.heartbeat_sequence = 0
        self.alive = True
        self.lock = threading.Lock()
        
        # local model for what nodes this one has seen
        self.peers = {}
        for p in peer_seeds:
            p = add_port(p)
            if p != self.ip:
                self.peers[p] = {"id": "?", "missed": 0, "alive": True}
        
    # Start the server socket and listen for incoming connections        
    def start(self):
        print(f"self.ip: {self.ip}, peer_seeds: {list(self.peers)}")
        threading.Thread(target=self.heartbeat, daemon=True).start()
    
    # leave the gossip circle    
    def stop_gossiping(self):
        self.alive = False
        
        #while under a lock look for who is alive and then set yourself to leave and tell everyone else youre leaving
        with self.lock:
            peer_targets = [p for p in self.peers if self.peers[p]["alive"]]
            
        for p in peer_targets:
            self.peer_sends(p, {"type": "leave", "id": self.id, "ip": self.ip, "heartbeat_sequence": self.heartbeat_sequence}, "/heartbeat")
            
        print(f"{self.id}: is leaving gossip train")
            
    #### receiving messages 
    
    # Process the incoming request and return a response
    def process_request(self, message):
        command = message.get("type", "").lower() # grab the message
        

        if command == "ping":
            self.merge(message.get("peers", {}))
            wanted_id = [] # place to hold artwork
            
            
            with get_connection() as conn:
                for id in message.get("ids", []):
                    if conn.execute("SELECT 1 FROM artworks WHERE id = ?", (id,)).fetchone() is None:
                        wanted_id.append(id)          
                
            return {
                "type": "pong",
                "from": self.id,
                "heartbeat_sequence": message.get("heartbeat_sequence"),
                "peers": self.current_peers(),
                "wanted_ids": wanted_id
            }
                
        elif command == "leave": # allows a node to leave the space
            leaving_ip = message.get("ip")
            with self.lock:
                for p, info in self.peers.items():
                    if p == leaving_ip or info["id"] == message.get("id"):
                        info["alive"] = False
              
                
                print(f"{self.id}: {leaving_ip} has left the gossip train")
                
                return {"type": "ack", "from": self.id}
            
        raise ValueError("Unknown command: " + command)
    
    ##### sending messages
    
    # self explanitory
    def ping(self):
        self.heartbeat_sequence += 1
        with get_connection() as conn:
            rows = conn.execute("SELECT id FROM artworks WHERE created_at >= ?", (time.time() - ttl,)).fetchall()
        
        return{
            
            "type": "ping",
            "from": self.id,
            "ip": self.ip,
            "heartbeat_sequence": self.heartbeat_sequence,
            "peers": self.current_peers(),
            "ids": [r[0] for r in rows]
            
        }
    
    # heartbeating 
    def heartbeat(self):
        while self.alive:
            
            with self.lock: # dont want available people to be changing on us
                eligible_victims = list(self.peers)
            
            targets = random.sample(eligible_victims, min(infect_spread, len(eligible_victims))) # how the pinging will spread (via the epidemic)

            # for peers that have been selected go ping them
            for p in targets:
                if not self.alive:
                    break # leave the round we are ded
                
                ping = self.ping()
                ack = self.peer_sends(p, ping, "/heartbeat")
                
                if ack is not None and ack.get("from") == self.id:
                    with self.lock:
                        del self.peers[p]
                    continue    
                        
                with self.lock: # when/if you get back an ack see if they are alive and healty or havent respond
                    if ack is None or ack.get("heartbeat_sequence") != ping.get("heartbeat_sequence"):
                        self.peers[p]["missed"] += 1
                        if self.peers[p]["missed"] >= max_missed and self.peers[p]["alive"]:
                            self.peers[p]["alive"] = False
                            print(f"{self.id} thinks {self.peers[p]['id']} is gone")
                    else:
                        self.peers[p]["id"] = ack.get("from")
                        self.peers[p]["missed"] = 0
                        self.peers[p]["alive"] = True
                                        
                if ack is None or ack.get("heartbeat_sequence") != ping.get("heartbeat_sequence"):
                    continue  
                
                # take newly seen nodes and add them to a seen nodes list
                self.merge(ack.get("peers", {}))
                
                # send other nodes what art they are missing
                if ack.get("wanted_ids"):
                    self.nntp_takethis(p, ack["wanted_ids"])      
                    
            time.sleep(t)  
                              
    # send around the artwork so we dont have to continuously go to the database aka replication by another name
    def nntp_takethis(self, target, ids):
        artworks = []
        
        with get_connection() as conn:
            for art_id in ids:
                row = conn.execute("SELECT id, artist, title, file_path, created_at FROM artworks WHERE id = ?",
                                   (art_id,)).fetchone()
                
                if row:
                    a_id, artist, title, file_path, created_at = row
                    tags = conn.execute("SELECT tag_type, tag_value FROM tags WHERE artwork_id = ?",
                    (art_id,)).fetchall()

                    image_b64 = None
                    image_filename = None
                    if file_path and file_path != "gossiped_metadata_only" and os.path.exists(file_path):
                        with open(file_path, "rb") as f:
                            image_b64 = base64.b64encode(f.read()).decode("ascii")
                        image_filename = os.path.basename(file_path)

                    artworks.append({
                        "event_type": "PUBLISH",
                        "from": self.id,
                        "artwork_id": row[0],
                        "artist": row[1],
                        "title": row[2],
                        "timestamp": row[4],
                        "tags": tags,
                        "image_filename": image_filename,
                        "image_b64": image_b64,
                    })
        
        for art in artworks:
            ack = self.peer_sends(target, art)
            
            if ack is None:
                print(f"Unable to send, {target} can't be reached") 
                return       
                    
    # how we send messages to other nodes   
    def peer_sends(self, target, msg, path="/gossip"):
        request = urllib.request.Request(
            
            f"http://{target}{path}",
            data = json.dumps(msg).encode("utf-8"),
            headers = {"Content-Type": "application/json"},
            method = "POST"
            
        )
        
        # read any responses gathered 
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return json.loads(response.read().decode("utf-8"))
            
        except (OSError, ValueError):
            return None
    
    # which nodes are alive from this node's perspective
    def current_peers(self):
        current = {}
        if self.ip:
            current[self.ip] = {"id": self.id}
        
        with self.lock:
            
            for p, info in self.peers.items():
                
                if info["alive"] and info["id"] != "?":
                    current[p] = {"id": info["id"]}
        
        return current   
     
    # if we happen to see a new node lets add it to our memory of seen and alive nodes           
    def merge(self, incoming):
        with self.lock:
            for p, info in incoming.items():
                if p == self.ip or p in self.peers or info["id"] == self.id:
                    continue
            
                self.peers[p] = {"id": info["id"], "missed": 0, "alive": True}
                print(f"{self.id}: {p} has joined the gossip train")