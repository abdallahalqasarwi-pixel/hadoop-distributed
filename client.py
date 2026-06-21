#!/usr/bin/env python3
from __future__ import annotations
import json
from pathlib import Path
import socket
import sys
import threading
import time
import subprocess

SCRIPT_DIR = Path(__file__).resolve().parent  # the dir holding client.py
LOOKUP_JAR = str(SCRIPT_DIR / "lookup-job" / "lookup.jar")


def send_json(sock, lock, obj):
    data = (json.dumps(obj) + "\n").encode("utf-8")
    try:
        with lock:
            sock.sendall(data)
        return True
    except OSError:
        return False


def line_reader(sock):
    buf = b""
    while True:
        try:
            chunk = sock.recv(4096)
        except OSError:
            return
        if not chunk:
            return
        buf += chunk
        while b"\n" in buf:
            line, buf = buf.split(b"\n", 1)
            if line.strip():
                yield line.decode("utf-8", errors="replace")


def get_my_ip() -> str:
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80))
        return s.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        s.close()


class Client:
    def __init__(self, my_id):
        self.my_id = my_id

        self.peer_srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.peer_srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.peer_srv.bind(("0.0.0.0", 0))
        self.peer_srv.listen()
        self.peer_port = self.peer_srv.getsockname()[1]

        self.peers = {}
        self.peers_lock = threading.Lock()

        self.pending = set()
        self.active_peer = None
        self.running = True

    def _register_in_hdfs(self) -> bool:
        userid = self.my_id
        ip = get_my_ip()
        port = self.peer_port
        timestamp = int(time.time())
        registration_info = f"{userid},{ip},{port},{timestamp}\n"
        file_path = f"registry/{userid}.txt"
        subprocess.run(
            ["hdfs", "dfs", "-mkdir", "-p", "registry"], capture_output=True, text=True
        )
        result = subprocess.run(
            ["hdfs", "dfs", "-put", "-f", "-", file_path],
            input=registration_info,
            text=True,
            capture_output=True,
        )
        return result.returncode == 0

    def _lookup_peer(self, target_id: str) -> tuple[str, int] | None:
        output_dir = f"output/{self.my_id}-{target_id}-{time.time_ns()}"
        try:
            job = subprocess.run(
                [
                    "hadoop",
                    "jar",
                    LOOKUP_JAR,
                    "LookupDriver",
                    "registry",
                    output_dir,
                    target_id,
                ],
                capture_output=True,
                text=True,
            )
            if job.returncode != 0:
                print(f"[client] MapReduce job failed: {job.stderr.strip()}")
                return None
            cat = subprocess.run(
                ["hdfs", "dfs", "-cat", f"{output_dir}/part-r-00000"],
                capture_output=True,
                text=True,
            )
            if not cat.returncode == 0:
                return None
            if cat.stdout.strip() == "":
                return None
            try:
                _, info = cat.stdout.strip().split("\t", 1)
                ip, port_str = info.split(",", 1)
                return ip, int(port_str)
            except ValueError:
                print("Malformed output from MapReduce job:", cat.stdout.strip())
                return None
        finally:
            subprocess.run(
                ["hdfs", "dfs", "-rm", "-r", "-f", output_dir],
                capture_output=True,
                text=True,
            )

    def start(self):
        if not self._register_in_hdfs():
            print("[client] WARNING: could not register in HDFS; peers won't find you")
        threading.Thread(target=self._peer_acceptor, daemon=True).start()
        self._input_loop()

    def _peer_acceptor(self):
        while self.running:
            try:
                sock, _ = self.peer_srv.accept()
            except OSError:
                return
            threading.Thread(
                target=self._handle_incoming_peer, args=(sock,), daemon=True
            ).start()

    def _handle_incoming_peer(self, sock):
        reader = line_reader(sock)
        peer_id = None
        for line in reader:
            try:
                msg = json.loads(line)
            except json.JSONDecodeError:
                continue
            if msg.get("type") == "HELLO":
                peer_id = msg.get("src")
                break
        if not peer_id:
            sock.close()
            return
        _, is_new = self._register_peer(peer_id, sock)
        if not is_new:
            sock.close()
            return
        print(f"\n[connected] '{peer_id}' connected to you")
        self._peer_reader(peer_id, sock, reader)

    def _register_peer(self, peer_id, sock):
        with self.peers_lock:
            existing = self.peers.get(peer_id)
            if existing:
                return existing, False
            entry = {"sock": sock, "lock": threading.Lock()}
            self.peers[peer_id] = entry
            return entry, True

    def _connect_to_peer(self, peer_id, ip, port):
        with self.peers_lock:
            if peer_id in self.peers:
                if peer_id in self.pending:
                    self.active_peer = peer_id
                    self.pending.discard(peer_id)
                    print(f"\n[chat] focus set to '{peer_id}'")
                return
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(5)
            sock.connect((ip, port))
            sock.settimeout(None)
        except OSError as e:
            print(f"\n[client] could not reach '{peer_id}' ({ip}:{port}): {e}")
            self.pending.discard(peer_id)
            return
        entry, is_new = self._register_peer(peer_id, sock)
        if not is_new:
            sock.close()
            if peer_id in self.pending:
                self.active_peer = peer_id
                self.pending.discard(peer_id)
            return
        send_json(sock, entry["lock"], {"type": "HELLO", "src": self.my_id})
        if peer_id in self.pending:
            self.active_peer = peer_id
            self.pending.discard(peer_id)
        print(f"\n[connected] now chatting with '{peer_id}'")
        threading.Thread(
            target=self._peer_reader,
            args=(peer_id, sock, line_reader(sock)),
            daemon=True,
        ).start()

    def _peer_reader(self, peer_id, sock, reader):
        for line in reader:
            try:
                msg = json.loads(line)
            except json.JSONDecodeError:
                continue
            if msg.get("type") == "CHAT":
                print(f"\n[{peer_id}] {msg.get('text', '')}")
                sys.stdout.write("> ")
                sys.stdout.flush()
        with self.peers_lock:
            self.peers.pop(peer_id, None)
            if self.active_peer == peer_id:
                self.active_peer = None
        print(f"\n[disconnected] '{peer_id}' left the chat")

    def _send_chat(self, peer_id, text):
        with self.peers_lock:
            entry = self.peers.get(peer_id)
        if not entry:
            print(f"[client] not connected to '{peer_id}'. Use /chat {peer_id}")
            return
        send_json(
            entry["sock"],
            entry["lock"],
            {
                "type": "CHAT",
                "src": self.my_id,
                "text": text,
            },
        )

    def _input_loop(self):
        print("Commands: /list  /chat <id>  /quit")
        while self.running:
            try:
                line = input("> ")
            except (EOFError, KeyboardInterrupt):
                break
            line = line.strip()
            if not line:
                continue

            if line == "/quit":
                break
            elif line == "/list":
                result = subprocess.run(
                    ["hdfs", "dfs", "-ls", "registry"],
                    capture_output=True,
                    text=True,
                )
                if result.returncode != 0:
                    print(result.stderr.strip() or "No peers registered.")
                    continue
                ids = []
                for entry in result.stdout.splitlines():
                    path = entry.split()[-1] if entry.split() else ""
                    if not path.endswith(
                        ".txt"
                    ):  # skips "Found N items", blanks, non-data lines
                        continue
                    ids.append(path.rsplit("/", 1)[-1].removesuffix(".txt"))
                print("Registered peers:", ", ".join(ids) or "(none)")
            elif line.startswith("/chat "):
                target = line.split(None, 1)[1].strip()
                if target == self.my_id:
                    print("[client] cannot chat with yourself")
                    continue
                # synchronous lookup replaces CONNECT_REQ / PEER_INFO
                print(
                    f"[client] looking up '{target}' via MapReduce, this takes a few seconds..."
                )
                result = self._lookup_peer(target)
                if result is None:
                    print(f"[client] no peer registered with id '{target}'")
                    continue
                ip, port = result
                self.pending.add(target)
                self._connect_to_peer(target, ip, port)

            else:
                if self.active_peer:
                    self._send_chat(self.active_peer, line)
                else:
                    print("[client] no active chat. Use /chat <id> first.")

        self.running = False
        print("[client] bye")


def main():
    if len(sys.argv) < 2:
        print("usage: python3 client.py <my_id>")
        sys.exit(1)
    my_id = sys.argv[1]
    Client(my_id).start()


if __name__ == "__main__":
    main()
