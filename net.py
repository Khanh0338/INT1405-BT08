"""RPC JSON một dòng qua TCP (dùng chung cho các lab 5, 7, 8, 9, 10, 12)."""
import json, socket, socketserver, threading

def rpc(port, msg, timeout=2.0):
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as s:
        f = s.makefile("rw", encoding="utf-8")
        f.write(json.dumps(msg) + "\n"); f.flush()
        line = f.readline()
    if not line:
        raise ConnectionError("không có phản hồi")
    return json.loads(line)

class _Server(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True

def serve(port, handler):
    """handler(msg) -> phản hồi. Trả về server đang chạy nền."""
    class H(socketserver.StreamRequestHandler):
        def handle(self):
            line = self.rfile.readline()
            if line:
                self.wfile.write((json.dumps(handler(json.loads(line))) + "\n").encode())
    srv = _Server(("127.0.0.1", port), H)
    threading.Thread(target=srv.serve_forever, args=(0.05,), daemon=True).start()
    return srv

def wait_port(port, seconds=10):
    import time
    end = time.time() + seconds
    while True:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close(); return
        except OSError:
            if time.time() > end: raise
            time.sleep(0.05)
