"""RpcServer over real HTTP — token gate, dialect shapes, events, artifacts."""

import json
import time
import urllib.error
import urllib.request

import pytest

from celestia_plugin.artifacts import ArtifactStore
from celestia_plugin.jobs import JobTable
from celestia_plugin.rpcserver import _EVENT_RING, RpcServer

TOKEN = "test-token-0123456789"


@pytest.fixture()
def server(tmp_path):
    """A fully wired server on an ephemeral port; yields (server, base_url)."""
    store = ArtifactStore(tmp_path / "artifacts")
    rpc = RpcServer(token=TOKEN, name="test-engine", version="0.1.0", artifacts=store)
    httpd = rpc.build_http_server("127.0.0.1", 0)
    host, port = httpd.server_address[:2]
    base = f"http://{host}:{port}"

    import threading

    thread = threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    thread.start()
    yield rpc, base
    httpd.shutdown()
    httpd.server_close()


def rpc_call(base, method, params=None, token=TOKEN, expect_status=200):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}).encode()
    req = urllib.request.Request(
        f"{base}/api/rpc?token={token}", data=body, headers={"Content-Type": "application/json"}
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def test_health_gate_answers_2xx(server):
    _, base = server
    with urllib.request.urlopen(f"{base}/health", timeout=5) as resp:
        payload = json.loads(resp.read().decode())
    assert resp.status == 200
    assert payload["ok"] is True
    assert payload["name"] == "test-engine"


def test_token_is_required_and_constant_time_checked(server):
    _, base = server
    status, payload = rpc_call(base, "engine.info", token="wrong-token")
    assert status == 401
    status, payload = rpc_call(base, "engine.info", token="")
    assert status == 401


def test_engine_info_builtin_lists_methods(server):
    _, base = server
    status, payload = rpc_call(base, "engine.info")
    assert status == 200
    assert payload["result"]["name"] == "test-engine"
    assert "events.poll" in payload["result"]["methods"]


def test_method_not_found(server):
    _, base = server
    status, payload = rpc_call(base, "no.such.method")
    assert status == 200
    assert payload["error"]["code"] == -32601


def test_handler_result_and_app_error(server):
    rpc, base = server

    @rpc.method("math.add")
    def add(params, _ctx):
        return {"sum": params["a"] + params["b"]}

    @rpc.method("math.guard")
    def guard(_params, _ctx):
        raise ValueError("bad input")

    status, payload = rpc_call(base, "math.add", {"a": 40, "b": 2})
    assert payload["result"] == {"sum": 42}

    status, payload = rpc_call(base, "math.guard")
    assert payload["error"]["code"] == -32603  # internal — unexpected exception
    assert "ValueError: bad input" in payload["error"]["message"]


def test_batch_answers_array(server):
    rpc, base = server
    rpc.register("ping.pong", lambda _p, _c: {"pong": True})
    body = json.dumps(
        [
            {"jsonrpc": "2.0", "id": 1, "method": "ping.pong"},
            {"jsonrpc": "2.0", "id": 2, "method": "ping.pong"},
        ]
    ).encode()
    req = urllib.request.Request(f"{base}/api/rpc?token={TOKEN}", data=body)
    with urllib.request.urlopen(req, timeout=5) as resp:
        payload = json.loads(resp.read().decode())
    assert isinstance(payload, list) and len(payload) == 2
    assert {row["id"] for row in payload} == {1, 2}


def test_notification_only_batch_answers_204(server):
    rpc, base = server
    seen = []
    rpc.register("note.take", lambda params, _c: seen.append(params) or None)
    body = json.dumps([{"jsonrpc": "2.0", "method": "note.take", "params": {"x": 1}}]).encode()
    req = urllib.request.Request(f"{base}/api/rpc?token={TOKEN}", data=body)
    with urllib.request.urlopen(req, timeout=5) as resp:
        assert resp.status == 204
    assert seen == [{"x": 1}]


def test_events_poll_reports_dropped_tail():
    """v0.2: the lossy ring now tells the poller what it missed — emit far
    past the ring size, then read from 0: dropped must equal the evicted
    head (first survivor - 1)."""
    rpc = RpcServer(token=TOKEN)
    total = _EVENT_RING + 200
    for i in range(total):
        rpc.emit("tick", {"i": i})
    result = rpc._events_poll({"since": 0}, _dummy_ctx())
    assert result["next"] == total
    assert len(result["events"]) == _EVENT_RING
    # first survivor's seq = total - ring; dropped = survivors_seq - 1
    assert result["dropped"] == total - _EVENT_RING
    # a fresh tail poll drops nothing
    result = rpc._events_poll({"since": total}, _dummy_ctx())
    assert result["dropped"] == 0 and result["events"] == []


def _dummy_ctx():
    from celestia_plugin.rpcserver import RequestContext

    return RequestContext(
        jobs=None, artifacts=None, server_name="t", server_version="0", remote_addr="127.0.0.1"
    )


def test_events_poll_on_never_emitted_server_is_clean():
    """P3-3: the empty-ring sentinel (`oldest = nxt + 1`) must yield a
    clean zero-drop answer, including for a stale `since`."""
    rpc = RpcServer(token=TOKEN)
    result = rpc._events_poll({"since": 0}, _dummy_ctx())
    assert result == {"events": [], "next": 0, "dropped": 0}
    result = rpc._events_poll({"since": 7}, _dummy_ctx())
    assert result["dropped"] == 0 and result["events"] == []


def test_serialization_variants_answer_500(server):
    """v0.2 red-test debt: ValueError (circular) and RecursionError (deep
    nesting) must answer the structured 500 like TypeError does."""
    rpc, base = server

    @rpc.method("bad.circular")
    def circular(_params, _ctx):
        d = {}
        d["self"] = d
        return d

    @rpc.method("bad.deep")
    def deep(_params, _ctx):
        value = []
        for _ in range(100_000):
            value = [value]
        return {"nest": value}

    for method in ("bad.circular", "bad.deep"):
        status, payload = rpc_call(base, method)
        assert status == 500, (method, status)
        assert payload["error"]["code"] == -32603
        assert "JSON-serializable" in payload["error"]["message"], method
    # server still alive
    status, _ = rpc_call(base, "engine.info")
    assert status == 200


def test_events_ring_roundtrip(server):
    rpc, base = server
    rpc.emit("jobs.progress", {"job_id": "j1", "frac": 0.5})
    status, payload = rpc_call(base, "events.poll", {"since": 0})
    events = payload["result"]["events"]
    assert events[0]["method"] == "jobs.progress"
    nxt = payload["result"]["next"]
    status, payload = rpc_call(base, "events.poll", {"since": nxt})
    assert payload["result"]["events"] == []


def test_artifact_register_and_fetch(server):
    rpc, base = server
    store = rpc.artifacts
    job_dir = store.job_dir("job0001abcd")
    (job_dir / "report.json").write_text('{"ok": true}')
    artifact = store.register("job0001abcd", "report.json")

    # no token → 401 (the artifact id is addressing, not authorization)
    with pytest.raises(urllib.error.HTTPError) as excinfo:
        urllib.request.urlopen(f"{base}/api/artifacts/{artifact.id}", timeout=5)
    assert excinfo.value.code == 401

    with urllib.request.urlopen(f"{base}/api/artifacts/{artifact.id}?token={TOKEN}", timeout=5) as resp:
        assert resp.status == 200
        assert json.loads(resp.read().decode()) == {"ok": True}


def test_unserializable_handler_result_answers_500_not_disconnect(server):
    """R2 N1: a handler returning a set used to TypeError past the JSON
    boundary and drop the connection. It must answer a structured 500 and
    keep serving."""
    rpc, base = server

    @rpc.method("bad.return")
    def bad(_params, _ctx):
        return {"trace": {"0x1f"}}  # a set is not JSON-serializable

    status, payload = rpc_call(base, "bad.return")
    assert status == 500
    assert payload["error"]["code"] == -32603
    assert "JSON-serializable" in payload["error"]["message"]
    # the server survives and keeps answering
    status, payload = rpc_call(base, "engine.info")
    assert status == 200


def test_concurrent_single_and_batch_keep_their_shapes(server):
    """R3-1 red test: the reply-shape flag used to be shared instance state,
    so a concurrent batch flipped a slow single request's reply into an
    array. Shapes must be per-call."""
    import threading
    import time

    rpc, base = server
    started = threading.Event()

    @rpc.method("slow.ping")
    def slow(_params, _ctx):
        started.set()
        time.sleep(0.5)
        return {"slow": True}

    @rpc.method("fast.ping")
    def fast(_params, _ctx):
        return {"fast": True}

    single_result = {}

    def single():
        status, payload = rpc_call(base, "slow.ping")
        single_result["payload"] = payload

    t1 = threading.Thread(target=single)
    t1.start()
    assert started.wait(5)  # slow handler is inside the dispatch loop now
    # an actual batch: two members, fired while the single is mid-dispatch
    def batch():
        body = json.dumps([
            {"jsonrpc": "2.0", "id": 21, "method": "fast.ping"},
            {"jsonrpc": "2.0", "id": 22, "method": "fast.ping"},
        ]).encode()
        req = urllib.request.Request(f"{base}/api/rpc?token={TOKEN}", data=body)
        with urllib.request.urlopen(req, timeout=5) as resp:
            resp.read()

    t2 = threading.Thread(target=batch)
    t2.start()
    t2.join(5)
    t1.join(5)
    payload = single_result["payload"]
    assert isinstance(payload, dict), f"single reply shape polluted by concurrent batch: {type(payload)}"
    assert payload["result"] == {"slow": True}


def test_batch_of_one_answers_array(server):
    """R2 N2: a batch with a single member is still a batch — the reply
    keeps the array shape (the chest fan-out lane rides it)."""
    rpc, base = server
    rpc.register("ping.pong", lambda _p, _c: {"pong": True})
    body = json.dumps([{"jsonrpc": "2.0", "id": 9, "method": "ping.pong"}]).encode()
    req = urllib.request.Request(f"{base}/api/rpc?token={TOKEN}", data=body)
    with urllib.request.urlopen(req, timeout=5) as resp:
        payload = json.loads(resp.read().decode())
    assert isinstance(payload, list) and payload[0]["result"] == {"pong": True}


def test_rpcserver_constructor_and_method_validation():
    with pytest.raises(ValueError):
        RpcServer(token="")
    with pytest.raises(ValueError):
        RpcServer(token="   ")
    for bad_timeout in (0, -1.0, float("nan"), float("inf"), True):
        with pytest.raises(ValueError):
            RpcServer(token=TOKEN, handler_timeout=bad_timeout)  # type: ignore[arg-type]
    rpc = RpcServer(token=TOKEN)
    for bad_name in ("", "/leading", " padded "):
        with pytest.raises(ValueError):
            rpc.register(bad_name, lambda _p, _c: None)


def test_parse_error_and_invalid_request_preserve_id_over_http(server):
    _, base = server
    # Parse error carries id: null per JSON-RPC 2.0 §5.
    req = urllib.request.Request(f"{base}/api/rpc?token={TOKEN}", data=b"{not json")
    with urllib.request.urlopen(req, timeout=5) as resp:
        payload = json.loads(resp.read().decode())
    assert payload == {
        "jsonrpc": "2.0",
        "id": None,
        "error": {"code": -32700, "message": payload["error"]["message"]},
    }

    # Invalid request with valid id=77 preserves id=77.
    req2 = urllib.request.Request(
        f"{base}/api/rpc?token={TOKEN}",
        data=json.dumps({"jsonrpc": "1.0", "id": 77, "method": "engine.info"}).encode(),
    )
    with urllib.request.urlopen(req2, timeout=5) as resp:
        payload2 = json.loads(resp.read().decode())
    assert payload2["id"] == 77
    assert payload2["error"]["code"] == -32600


def test_chunked_transfer_rejected_and_short_body_returns_400_not_stale(server):
    import socket

    rpc, base = server
    seen = []
    rpc.register("echo.seen", lambda params, _c: seen.append(params) or {"ok": True})
    host, port_s = base.split("//")[1].split(":")
    port = int(port_s)

    # 1) Chunked transfer rejected with 411 instead of silently executing twice.
    sock = socket.create_connection((host, port), timeout=5)
    try:
        raw_req = (
            f"POST /api/rpc?token={TOKEN} HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            "Transfer-Encoding: chunked\r\n"
            "Connection: close\r\n\r\n"
            "0\r\n\r\n"
        ).encode()
        sock.sendall(raw_req)
        resp = b""
        while chunk := sock.recv(4096):
            resp += chunk
        assert resp.startswith(b"HTTP/1.1 411"), resp[:120]
    finally:
        sock.close()
    assert seen == []

    # 2) Truncated body (declared 120 bytes, only 10 sent then EOF) returns 400
    #    and never dispatches stale truncated bytes.
    sock2 = socket.create_connection((host, port), timeout=5)
    try:
        body_part = b'{"jsonrpc"'
        raw_req2 = (
            f"POST /api/rpc?token={TOKEN} HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            f"Content-Length: 120\r\n"
            "Connection: close\r\n\r\n"
        ).encode() + body_part
        sock2.sendall(raw_req2)
        sock2.shutdown(socket.SHUT_WR)
        resp2 = b""
        while chunk := sock2.recv(4096):
            resp2 += chunk
        assert resp2.startswith(b"HTTP/1.1 400"), resp2[:120]
    finally:
        sock2.close()
    assert seen == []

    # 3) Negative and non-ASCII Content-Length return 400 cleanly.
    for bad_cl in ("-5", "+5", "abc"):
        s = socket.create_connection((host, port), timeout=5)
        try:
            s.sendall(
                (
                    f"POST /api/rpc?token={TOKEN} HTTP/1.1\r\n"
                    f"Host: {host}:{port}\r\n"
                    f"Content-Length: {bad_cl}\r\n"
                    "Connection: close\r\n\r\n"
                ).encode()
            )
            r = b""
            while c := s.recv(4096):
                r += c
            assert r.startswith(b"HTTP/1.1 400"), (bad_cl, r[:120])
        finally:
            s.close()


def test_artifact_nested_path_and_post_register_symlink_swap_over_http(server, tmp_path):
    rpc, base = server
    store = rpc.artifacts
    job_dir = store.job_dir("job0002abcd")
    f = job_dir / "data.bin"
    f.write_bytes(b"abc")
    art = store.register("job0002abcd", "data.bin")

    # Nested path under /api/artifacts/ is rejected as 404.
    with pytest.raises(urllib.error.HTTPError) as exc_nested:
        urllib.request.urlopen(f"{base}/api/artifacts/a/{art.id}?token={TOKEN}", timeout=5)
    assert exc_nested.value.code == 404

    # Symlink swapped in after registration answers 500 (O_NOFOLLOW catches TOCTOU).
    outside = tmp_path / "secret.txt"
    outside.write_bytes(b"secret")
    f.unlink()
    f.symlink_to(outside)
    with pytest.raises(urllib.error.HTTPError) as exc_swap:
        urllib.request.urlopen(f"{base}/api/artifacts/{art.id}?token={TOKEN}", timeout=5)
    assert exc_swap.value.code == 500


def test_oversized_body_answers_413(server):
    """The size gate fires on the header, before any body byte is read —
    so the probe sends a huge Content-Length with only a stub of body and
    reads the early 413 off a raw socket (a full 8 MB send would just hit
    a broken pipe against a server that stopped reading)."""
    import socket

    _, base = server
    host, port = base.split("//")[1].split(":")
    sock = socket.create_connection((host, int(port)), timeout=10)
    try:
        head = (
            f"POST /api/rpc?token={TOKEN} HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            "Content-Type: application/json\r\n"
            "Connection: close\r\n"
            f"Content-Length: {8 * 1024 * 1024 + 1}\r\n\r\n"
        ).encode()
        sock.sendall(head + b'{"jsonrpc":"2.0"')  # stub; the gate fires first
        data = b""
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                break
            data += chunk
        assert data.startswith(b"HTTP/1.1 413"), data[:120]
    finally:
        sock.close()


def test_slow_client_socket_times_out(tmp_path):
    """R2 F5 red-test gap: with a short handler_timeout a connection that
    sends nothing loses the socket instead of pinning the thread."""
    import socket
    import time

    rpc = RpcServer(token=TOKEN, handler_timeout=0.5)
    httpd = rpc.build_http_server("127.0.0.1", 0)
    host, port = httpd.server_address[:2]
    import threading

    threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
    try:
        sock = socket.create_connection((host, port), timeout=5)
        sock.settimeout(5)
        start = time.time()
        assert sock.recv(1024) == b""  # server closed the silent connection
        assert time.time() - start < 3  # ~handler_timeout, not forever
        sock.close()
    finally:
        httpd.shutdown()
        httpd.server_close()


def test_early_answer_does_not_poison_keep_alive_connection(server):
    """Reset-round N1: a 401 used to leave the unread request body in the
    socket, so the NEXT request on the same keep-alive connection was
    parsed against garbage ('400 Bad request syntax'). The connection now
    half-closes after an early answer — the victim request gets its own
    clean connection."""
    import http.client
    import urllib.parse

    _, base = server
    parsed = urllib.parse.urlsplit(base)
    conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=5)

    # first: wrong token → 401 (server must close after this)
    bad = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "engine.info"}).encode()
    conn.request("POST", "/api/rpc?token=wrong", body=bad,
                 headers={"Content-Type": "application/json"})
    resp = conn.getresponse()
    assert resp.status == 401
    resp.read()

    # The server must have marked the connection for closing (the unread
    # body cannot stay in the socket). Reuse therefore ends in a CLEAN
    # disconnect — not the "400 Bad request syntax" garbage the poisoned
    # connection used to answer — and a fresh connection serves normally.
    good = json.dumps({"jsonrpc": "2.0", "id": 2, "method": "engine.info"}).encode()
    # With the half-close announced on the wire, http.client transparently
    # reconnects and gets its answer; without the announcement it meets a
    # clean disconnect. Both are correct. The POISONED form — an actual
    # "400 Bad request syntax" reply riding the dead connection — fails
    # the status assertion below.
    outcome = "clean-disconnect"
    try:
        conn.request("POST", f"/api/rpc?token={TOKEN}", body=good,
                     headers={"Content-Type": "application/json"})
        resp = conn.getresponse()
        body = json.loads(resp.read().decode())
        assert resp.status == 200, f"poisoned reply: {resp.status}"
        assert body["result"]["name"] == "test-engine"
        outcome = "transparent-reconnect"
    except (http.client.RemoteDisconnected, BrokenPipeError, ConnectionResetError):
        pass
    conn.close()
    assert outcome in ("clean-disconnect", "transparent-reconnect")

    conn2 = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=5)
    conn2.request("POST", f"/api/rpc?token={TOKEN}", body=good,
                  headers={"Content-Type": "application/json"})
    resp = conn2.getresponse()
    body = json.loads(resp.read().decode())
    assert resp.status == 200
    assert body["result"]["name"] == "test-engine"
    conn2.close()


def test_negative_content_length_answers_400(server):
    """Reset-round N2: int('-5') parsed fine but read(-5) blew the thread
    with no HTTP answer at all. The gate must catch it."""
    import socket

    _, base = server
    host, port = base.split("//")[1].split(":")
    sock = socket.create_connection((host, int(port)), timeout=10)
    try:
        head = (
            f"POST /api/rpc?token={TOKEN} HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            "Content-Type: application/json\r\n"
            "Connection: close\r\n"
            "Content-Length: -5\r\n\r\n"
        ).encode()
        sock.sendall(head)
        data = b""
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                break
            data += chunk
        assert data.startswith(b"HTTP/1.1 400"), data[:120]
    finally:
        sock.close()


def test_non_ascii_token_answers_401_not_broken_pipe(server):
    """hmac.compare_digest(str) raises on non-ASCII — the gate must answer
    401 instead of dropping the connection. Real clients percent-encode
    query strings, so that is the wire shape we exercise."""
    import urllib.parse

    _, base = server
    encoded = urllib.parse.quote("tökén-非ascii")
    req = urllib.request.Request(f"{base}/api/rpc?token={encoded}", data=b"{}")
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            status = resp.status
    except urllib.error.HTTPError as exc:
        status = exc.code
    assert status == 401


def test_artifact_fetch_404(server):
    _, base = server
    with pytest.raises(urllib.error.HTTPError) as excinfo:
        urllib.request.urlopen(f"{base}/api/artifacts/doesnotexist?token={TOKEN}", timeout=5)
    assert excinfo.value.code == 404


def test_wrong_path_404(server):
    _, base = server
    req = urllib.request.Request(f"{base}/api/other?token={TOKEN}", data=b"{}")
    with pytest.raises(urllib.error.HTTPError) as excinfo:
        urllib.request.urlopen(req, timeout=5)
    assert excinfo.value.code == 404


def test_job_events_flow_into_ring():
    """The jobs table wired to emit() must land lifecycle events in the ring
    — that is the streaming lane chest pollers consume."""
    rpc = RpcServer(token=TOKEN, jobs=JobTable())
    job = rpc.jobs.submit("quick", lambda _job: {"ok": True})
    deadline = time.time() + 5
    while time.time() < deadline:
        rows = rpc.jobs.list()
        if rows[0]["state"] in ("succeeded", "failed", "cancelled"):
            break
        time.sleep(0.01)
    events = [payload for _seq, payload in rpc._events]
    kinds = [event["method"] for event in events]
    assert "jobs.succeeded" in kinds
    assert events[kinds.index("jobs.succeeded")]["params"]["job_id"] == job.id
