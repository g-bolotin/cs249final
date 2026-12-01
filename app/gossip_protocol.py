import json
import os
import random
import sqlite3
import threading
import time
import socket
import urllib.request
from app.db import get_db_path

infect_spread = int(os.getenv("INFECT_SPREAD", "2")) # how many random nodes get pinged 
t = int(os.getenv("HEARTBEAT_INTERVAL", "2")) # time between heartbeats
max_missed = int(os.getenv("MAX_MISSED", "3")) # how many heartbeats can be missed before a node is considered dead
ttl = int(os.getenv("TTL", "3600")) # how long artwork stays around in seconds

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

        self.serverSocket = None
        self.heartbeat_sequence = 0
        self.time = time.time()
        self.alive = True
        self.lock = threading.Lock()
        
        self.peers = {}
        for p in peer_seeds:
            p = add_port(p)
            if p != self.ip:
                self.peers[p] = {"id": "?", "last_heartbeat": time.time(), "alive": True}
        
        # failure detection
        self.whoisalive = {p: True for p in self.peer_seeds}
        self.missed_heartbeats = {p: 0 for p in self.peer_seeds}
        self.alive_lock = threading.Lock()
        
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
            
    def connection(self):
        while True:
            try:
                clientSocket, addr = self.serverSocket.accept() # accept le connection
                print(f"connection from {addr} has been established") #get rid of later tis for debugging
                threading.Thread(target=self.listen_linda, args=(clientSocket, addr), daemon=True).start()
            
            except Exception as e:
                print(f"error occurred while accepting connection: {e}")
                break
            
    def listen_linda(self, clientSocket, text):
        data = b""
        
        try:
            while True: # while listening for a message
                data_chunk = clientSocket.recv(1024)
                
                if not data_chunk:
                    break
                
                data += data_chunk
                
                while b"\n" in data: # rip up the data into something we can read
                    line, data = data.split(b"\n", 1)
                    text = line.decode("utf-8").strip()
                    
                    if not text: 
                        continue
                    
                    try:
                        response = self.process_request(text) # send the response to the processing block
                    except ValueError:
                        response = json.dumps(create_error("BAD_REQUEST", "invalid JSON"))
                    
                    if response is None:
                        clientSocket.sendall((json.dumps({"status": "ok", "operation": "quit"}) + "\n" ).encode("utf-8"))
                        return
                    
                    clientSocket.sendall((response + "\n").encode("utf-8")) # take the response and send into the ether
                
        except socket.timeout:
            print("socket timeouted")
        
        except Exception as e:
            print(f"error occurred: {e}")
        
        finally:
            clientSocket.close()
    
    # Process the incoming request and return a response
    def process_request(self, message):
        command = message.get("type", "").lower() # grab the message
        

        if command == "ping":
            self.merge(message.get("peers", {}))
            wanted_id = [] # place to hold artwork
            
            
            with sqlite3.connect(get_db_path()) as conn:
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
        with sqlite3.connect(get_db_path()) as conn:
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
        
        with sqlite3.connect(get_db_path()) as conn:
            for art_id in ids:
                row = conn.execute("SELECT id, artist, title, created_at FROM artworks WHERE id = ?", 
                                   (art_id,)).fetchone()
                
                if row:
                    tags = conn.execute("SELECT tag_type, tag_value FROM tags WHERE artwork_id = ?",
                    (art_id,)).fetchall()
                    
                    artworks.append({"event_type": "PUBLISH", "from": self.id, "artwork_id": row[0], "artist": row[1], "title": row[2], "timestamp": row[3], "tags": tags})
        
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
            with urllib.request.urlopen(request, timeout=2) as response:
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
                view[p] = {"id": info["id"], "last_heartbeat": info["last_heartbeat"], "alive": info["alive"]}
        return view
    
    def merge(self, incoming_peers):
        now = time.time()
        with self.lock:
            for p, info in incoming.items():
                if p == self.ip or p in self.peers or info["id"] == self.id:
                    continue
                
                mine = self.peers.get(p)
                if p not in self.peers or info["last_heartbeat"] > self.peers[p]["last_heartbeat"]:
                    self.peers[p] = {"id": info["id"], "last_heartbeat": info["last_heartbeat"], "alive": True}
                    print (f"{self.id}: merged peer {p} with last heartbeat {info['last_heartbeat']}")
                    
                elif info["heartbeat_sequence"] > self.peers[p]["heartbeat_sequence"]:
                    if mine["status"] in ("left", "dead"):
                        print(f"{self.id}: ignoring heartbeat from {p} because it has left or is dead")
                    mine["id"] = info["id"]
                    mine["last_heartbeat"] = now
                    mine["status"] = "alive"
                    mine["heartbeat_sequence"] = info["heartbeat_sequence"]