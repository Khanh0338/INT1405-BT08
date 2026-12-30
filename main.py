"""5 bản sao (tiến trình riêng, TCP): quorum Gifford, gossip push-pull, tombstone."""
import multiprocessing as mp, random, sys, threading, time
from net import rpc, serve, wait_port

N = 5
BASE = 9800
GOSSIP_EVERY = 2.0
TOMBSTONE_TTL = 30.0        # T_cleanup

def newer(a, b):
    """So (version, writer) để hai bản ghi cùng version vẫn hội tụ."""
    return b is None or (a["ver"], a["writer"]) > (b["ver"], b["writer"])

def run_replica(sid):
    store, lock, blocked = {}, threading.Lock(), {"on": True}   # on=True: tạm tắt gossip

    def merge(entries):
        changed = []
        with lock:
            for k, e in entries.items():
                expired = e["tomb"] and time.time() - e["at"] > TOMBSTONE_TTL
                if not expired and newer(e, store.get(k)):
                    store[k] = e; changed.append(k)
        return changed

    def handle(m):
        op = m["op"]
        if op == "get": return {"entry": store.get(m["key"])}
        if op == "put": merge({m["key"]: m["entry"]}); return {"ok": True}
        if op == "dump": return {"store": store}
        if op == "gossip_switch": blocked["on"] = not m["enabled"]; return {"ok": True}
        if op == "sync":                       # PULL + PUSH
            with lock: mine = dict(store)
            reply = {k: e for k, e in mine.items() if newer(e, m["store"].get(k))}
            merge(m["store"]); return {"store": reply}

    serve(BASE + sid, handle)
    rng = random.Random(sid)
    while True:
        time.sleep(GOSSIP_EVERY * rng.uniform(0.8, 1.2))
        if blocked["on"]: continue
        peer = rng.choice([i for i in range(1, N + 1) if i != sid])
        try:
            with lock: mine = dict(store)
            got = rpc(BASE + peer, {"op": "sync", "store": mine}, timeout=0.5)["store"]
            for k in merge(got):
                e = store[k]
                val = "TOMBSTONE" if e["tomb"] else repr(e["val"])
                print(f"[GOSSIP] S{sid} <-> S{peer}: S{sid} cập nhật {k}={val} (Ver {e['ver']})", flush=True)
            with lock:  # dọn tombstone quá hạn
                for k in [k for k, e in store.items() if e["tomb"] and time.time() - e["at"] > TOMBSTONE_TTL]:
                    del store[k]
        except OSError:
            pass

class Client:
    def __init__(self, nr=3, nw=3, name=1):
        if nr + nw <= N or nw <= N / 2:
            raise ValueError(f"Cấu hình quorum sai: cần NR+NW>{N} và NW>{N/2} (NR={nr}, NW={nw})")
        self.nr, self.nw, self.name = nr, nw, name

    def collect(self, key, need):
        got = {}
        for i in random.sample(range(1, N + 1), N):     # quorum chọn ngẫu nhiên
            try: got[i] = rpc(BASE + i, {"op": "get", "key": key}, 0.5)["entry"]
            except OSError: continue
            if len(got) == need: return got
        raise RuntimeError(f"Không đủ quorum: cần {need}, chỉ có {len(got)}")

    def put(self, key, val, tomb=False):
        got = self.collect(key, self.nw)        # lấy version lớn nhất trong write quorum
        ver = 1 + max((e["ver"] for e in got.values() if e), default=0)
        entry = {"ver": ver, "val": val, "tomb": tomb, "writer": self.name, "at": time.time()}
        for i in got:
            rpc(BASE + i, {"op": "put", "key": key, "entry": entry})
        what = "Delete key='%s' -> Tombstone" % key if tomb else "Write key='%s' val='%s'" % (key, val)
        print(f"[CLIENT] {what} (NW={self.nw}): " + " | ".join(f"[S{i}] ACK Ver {ver}" for i in got), flush=True)

    def delete(self, key): self.put(key, None, tomb=True)

    def get(self, key):
        got = self.collect(key, self.nr)
        print(f"[CLIENT] Read key={key!r} (NR={self.nr}) từ " + ", ".join(f"S{i}" for i in sorted(got)), flush=True)
        best = None
        for e in got.values():
            if e and newer(e, best): best = e
        return None if best is None or best["tomb"] else best["val"]

def versions(key):
    out = []
    for i in range(1, N + 1):
        try:
            e = rpc(BASE + i, {"op": "dump"}, 0.5)["store"].get(key)
            out.append(f"S{i}=" + ("-" if not e else f"v{e['ver']}" + ("†" if e["tomb"] else "")))
        except OSError:
            out.append(f"S{i}=DOWN")
    return " ".join(out)

def switch(on):
    for i in range(1, N + 1):
        try: rpc(BASE + i, {"op": "gossip_switch", "enabled": on})
        except OSError: pass

def wait_converged(key, ver, seconds=30):
    end = time.time() + seconds
    while time.time() < end:
        es = [rpc(BASE + i, {"op": "dump"})["store"].get(key) for i in range(1, N + 1)]
        if all(e and e["ver"] == ver for e in es): return
        time.sleep(0.2)
    raise AssertionError("không hội tụ")

def spawn(i):
    p = mp.Process(target=run_replica, args=(i,), daemon=True); p.start(); wait_port(BASE + i); return p

def main():
    random.seed(7)
    procs = {i: spawn(i) for i in range(1, N + 1)}
    c = Client(nr=3, nw=3)

    print("=== 1. Ghi theo write quorum ===")
    c.put("user1", "Bob")
    print("[SYSTEM] Committed. Node ngoài write quorum còn thiếu:", versions("user1"))
    assert c.get("user1") == "Bob"

    print("\n=== 2. Anti-entropy push-pull hội tụ ===")
    switch(True); wait_converged("user1", 1); switch(False); time.sleep(0.2)
    print("[SYSTEM]", versions("user1"))

    print("\n=== 3. Xoá bằng death certificate ===")
    c.delete("user1")
    print("[SYSTEM] Trước gossip:", versions("user1"))
    assert c.get("user1") is None
    switch(True); wait_converged("user1", 2)
    print("[SYSTEM] All nodes converged via Tombstone gossip:", versions("user1"))
    assert c.get("user1") is None

    print("\n=== 4. Chịu lỗi ===")
    switch(False)
    procs[1].kill(); procs[2].kill(); time.sleep(0.2)
    c.put("user2", "Lan"); assert c.get("user2") == "Lan"
    print("[SYSTEM] Mất 2 node vẫn đọc/ghi được:", versions("user2"))
    procs[3].kill(); time.sleep(0.2)
    try: c.put("user3", "X"); raise AssertionError("phải thất bại")
    except RuntimeError as e: print("[CLIENT]", e)

    print("\n=== 5. Kiểm tra cấu hình quorum ===")
    for nr, nw in [(1, 5), (3, 3), (2, 2), (4, 2)]:
        try: Client(nr, nw); print(f"NR={nr}, NW={nw}: hợp lệ")
        except ValueError as e: print(e)
    for p in procs.values(): p.kill()

if __name__ == "__main__":
    main()
