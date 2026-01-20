import argparse
import threading
import time
import random
import requests
from flask import Flask, request, jsonify

app = Flask(__name__)

# ================== GLOBAL STATE ==================
node_id = None
peers = {}

state = "Follower"          # Follower | Candidate | Leader
current_term = 0
voted_for = None
last_heartbeat = time.time()

log = []                   # replicated log
commit_index = -1

# ================== RPC HANDLERS ==================

@app.route("/ping", methods=["POST"])
def ping():
    global last_heartbeat
    last_heartbeat = time.time()
    return jsonify({"ok": True})


@app.route("/request_vote", methods=["POST"])
def request_vote():
    global current_term, state, voted_for, last_heartbeat

    data = request.json
    term = data["term"]
    candidate_id = data["candidate_id"]

    if term > current_term:
        current_term = term
        state = "Follower"
        voted_for = None

    vote_granted = False
    if term == current_term and voted_for is None:
        voted_for = candidate_id
        vote_granted = True
        last_heartbeat = time.time()
        print(f"[Node {node_id}] Voted for {candidate_id} (term {term})")

    return jsonify({
        "term": current_term,
        "voteGranted": vote_granted
    })


@app.route("/append_entries", methods=["POST"])
def append_entries():
    global log, last_heartbeat

    data = request.json
    entries = data["entries"]
    index = data["index"]

    last_heartbeat = time.time()

    if index == len(log):
        log.extend(entries)
        print(f"[Node {node_id}] Append success")
        return jsonify({"success": True})

    return jsonify({"success": False})


@app.route("/client_command", methods=["POST"])
def client_command():
    global log, commit_index

    if state != "Leader":
        return jsonify({"ok": False, "error": "not leader"}), 400

    cmd = request.json.get("cmd")
    log.append(cmd)
    index = len(log) - 1

    print(f"[Leader {node_id}] Append log entry: {cmd}")

    acks = 1  # leader itself

    for peer in peers.values():
        try:
            r = requests.post(
                f"{peer}/append_entries",
                json={
                    "term": current_term,
                    "leader": node_id,
                    "entries": [cmd],
                    "index": index
                },
                timeout=1
            ).json()

            if r.get("success"):
                acks += 1
        except:
            pass

    if acks > (len(peers) + 1) // 2:
        commit_index = index
        print(f"[Leader {node_id}] Entry committed (index={index})")

    return jsonify({
        "ok": True,
        "committed": commit_index == index
    })

# ================== BACKGROUND TASKS ==================

def election_loop():
    global state, current_term, voted_for, last_heartbeat

    while True:
        timeout = random.uniform(3, 5)
        time.sleep(timeout)

        if state == "Leader":
            continue

        if time.time() - last_heartbeat >= timeout:
            state = "Candidate"
            current_term += 1
            voted_for = node_id
            votes = 1

            print(f"[Node {node_id}] Timeout → Candidate (term {current_term})")

            for peer in peers.values():
                try:
                    r = requests.post(
                        f"{peer}/request_vote",
                        json={
                            "term": current_term,
                            "candidate_id": node_id
                        },
                        timeout=1
                    ).json()

                    if r.get("voteGranted"):
                        votes += 1
                except:
                    pass

            if votes > (len(peers) + 1) // 2:
                state = "Leader"
                print(f"[Node {node_id}] Became Leader (term {current_term})")
                last_heartbeat = time.time()


def heartbeat_loop():
    while True:
        time.sleep(1)

        if state == "Leader":
            for peer in peers.values():
                try:
                    requests.post(
                        f"{peer}/ping",
                        json={"from": node_id},
                        timeout=1
                    )
                except:
                    pass

# ================== MAIN ==================

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--peers", required=True)
    args = parser.parse_args()

    node_id = args.id
    for p in args.peers.split(","):
        pid, port = p.split(":")
        peers[pid] = f"http://127.0.0.1:{port}"

    print(f"[Node {node_id}] Started")

    threading.Thread(target=election_loop, daemon=True).start()
    threading.Thread(target=heartbeat_loop, daemon=True).start()

    app.run(host="0.0.0.0", port=args.port)
