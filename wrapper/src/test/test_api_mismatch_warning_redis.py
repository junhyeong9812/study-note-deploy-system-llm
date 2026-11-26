"""머리글과 본문이 어긋날 때의 경고 한 줄 — 서버 로그(stdout)에만 남고 Redis 로는 보내지 않는다.

경고는 배포 순서가 어긋났거나 이상한 호출이 있을 때만 나는 진단 줄이다. 그 요청의 다른 줄은 이미
추적의 ID 로 Redis 에 간다. 그래서 경고는 Redis 로 가는 길(기다림 · 줄 서기 · 순서 · 종료 지연)을 타지 않는다:
- 경고 줄은 그 요청의 stdout 첫 줄 · WARNING · 한 번이고, Redis 쪽은 그 줄을 한 번도 받지 않는다.
- Redis 로 보내는 호출 수는 어긋난 요청과 어긋나지 않은 요청이 같다. 다른 줄은 지금처럼 Redis 로 간다.
- Redis 쪽이 모든 줄을 붙잡아도 채팅의 첫 바이트가 나온다(첫 바이트 앞에 Redis 를 기다리는 줄이 없다).
- 뒤에서 도는 일(태스크)을 만들지 않는다.

실제 uvicorn 에 소켓으로 붙는다 — 첫 바이트가 언제 나오는지는 서버를 거쳐야 보인다.
Redis 쪽은 `app.logger._sink`(Redis 로 보내는 유일한 길)를 가짜로 바꿔 끼운다."""
import asyncio
import json
import logging
import re
import socket
import threading
import time
from pathlib import Path

import httpx
import pytest
import respx
import uvicorn

import app as app_package
from app import logger as logger_module
from app.app import app
from app.logger import SERVER_NAME

OLLAMA = "http://ollama:11434"
GOOD = ('{"intent":"LSM 트리 검색","keywords":["LSM-Tree"],'
        '"expanded":["Log-Structured Merge"],"filters":{"topic":"cs","doc_kind":"summary"}}')
HEADER_ID = "trace-h1"
BODY_ID = "body-b1"
SAME_ID = "trace-same"
WARNING_TEXT = "request id mismatch"
WARNING_LINE = f"{HEADER_ID}:{SERVER_NAME}:{WARNING_TEXT}: header=ok body={BODY_ID}"
HOLD_CONTENT = "hold"                    # 이 내용의 채팅은 첫 토큰 뒤 끝나지 않는다(슬롯을 붙잡는 용도)
SOURCE_ROOT = Path(app_package.__file__).resolve().parents[1]   # wrapper/src — app 과 test 의 코드
GUARD_SECONDS = 5.0      # 실패했을 때 멈춰 서지 않게 하는 상한일 뿐 — 판정은 이벤트로 한다


class RecordingSink:
    """`_RedisSink` 자리의 가짜. 받은 줄을 모두 적는다. hold_all 이면 풀어 줄 때까지 어떤 줄도 끝내지 않는다."""

    def __init__(self, hold_all: bool = False):
        self.hold_all = hold_all
        self.lock = threading.Lock()
        self.calls: list[tuple[str, str]] = []
        self.held: list[tuple[asyncio.AbstractEventLoop, asyncio.Future]] = []
        self.released = False

    async def send(self, level: str, line: str) -> None:
        with self.lock:
            self.calls.append((level, line))
        if not self.hold_all:
            return
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        with self.lock:
            if self.released:
                return
            self.held.append((loop, future))
        await future

    def lines(self) -> list[str]:
        with self.lock:
            return [line for _, line in self.calls]

    def release_all(self) -> None:
        with self.lock:
            self.released = True
            held, self.held = self.held, []
        for loop, future in held:
            loop.call_soon_threadsafe(lambda target=future: target.done() or target.set_result(None))


class TaskWatcher:
    """서버 루프에서 만들어지는 태스크 가운데 코루틴이 wrapper/src 의 코드인 것을 센다."""

    def __init__(self):
        self.lock = threading.Lock()
        self.created = 0
        self.loop: asyncio.AbstractEventLoop | None = None

    def install(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop

        def factory(event_loop, coroutine, **keyword_arguments):
            code = getattr(coroutine, "cr_code", None)
            if code is not None and Path(code.co_filename).resolve().is_relative_to(SOURCE_ROOT):
                with self.lock:
                    self.created += 1
            return asyncio.Task(coroutine, loop=event_loop, **keyword_arguments)

        loop.set_task_factory(factory)

    def count(self) -> int:
        with self.lock:
            return self.created


def ollama_response(request: httpx.Request) -> httpx.Response:
    """rewrite(stream=False)에는 바로 답을. 채팅은 "a" 한 토큰 뒤 끝 — 내용이 hold 면 첫 토큰 뒤 한참 멈춘다."""
    body = json.loads(request.content)
    if body.get("stream") is False:
        return httpx.Response(200, json={"message": {"content": GOOD}})
    if body["messages"][-1]["content"] != HOLD_CONTENT:
        return httpx.Response(200, content=b'{"message":{"content":"a"}}\n{"done":true}\n')

    async def never_ending():
        yield b'{"message":{"content":"a"}}\n'
        await asyncio.sleep(60)
        yield b'{"done":true}\n'
    return httpx.Response(200, content=never_ending())


@pytest.fixture
def live(monkeypatch, caplog):
    """launch(sink) → (port, watcher). 끝나면 연결을 닫고 붙잡힌 줄을 풀고 서버를 끈다."""
    caplog.set_level(logging.INFO)
    servers = []
    connections: list[socket.socket] = []

    def launch(sink: RecordingSink):
        monkeypatch.setattr(logger_module, "_sink", sink)
        watcher = TaskWatcher()

        async def watched_app(scope, receive, send):
            if scope["type"] == "lifespan" and watcher.loop is None:
                watcher.install(asyncio.get_running_loop())
            await app(scope, receive, send)

        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        listener.close()
        server = uvicorn.Server(uvicorn.Config(watched_app, host="127.0.0.1", port=port, log_level="warning",
                                               timeout_graceful_shutdown=1))
        thread = threading.Thread(target=server.run, daemon=True)
        thread.start()
        deadline = time.time() + GUARD_SECONDS
        while not server.started and time.time() < deadline:
            time.sleep(0.02)
        assert server.started
        servers.append((server, thread, sink))
        return port, watcher

    with respx.mock(assert_all_called=False) as router:
        router.post(f"{OLLAMA}/api/chat").mock(side_effect=ollama_response)
        yield launch, connections
        for connection in connections:
            connection.close()
        for server, thread, sink in servers:
            sink.release_all()
            server.should_exit = True
            thread.join(GUARD_SECONDS)


# --- 소켓 도우미 ----------------------------------------------------------------------------

def send_request(connections, port: int, path: str, body: dict, headers: dict[str, str]) -> socket.socket:
    payload = json.dumps(body).encode()
    header_lines = "".join(f"{name}: {value}\r\n" for name, value in headers.items()).encode()
    connection = socket.create_connection(("127.0.0.1", port), timeout=GUARD_SECONDS)
    connections.append(connection)
    connection.sendall(b"POST " + path.encode() + b" HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\n"
                       + header_lines + b"Content-Length: %d\r\n\r\n" % len(payload) + payload)
    return connection


def read_until(connection: socket.socket, marker: bytes, received: bytes = b"") -> bytes:
    """marker 가 올 때까지 읽는다. 상한 안에 안 오면 socket.timeout 으로 실패한다."""
    while marker not in received:
        chunk = connection.recv(4096)
        assert chunk, f"연결이 먼저 닫혔다: {received!r}"
        received += chunk
    return received


def read_head(connection: socket.socket) -> tuple[int, bytes, bytes]:
    head, _, rest = read_until(connection, b"\r\n\r\n").partition(b"\r\n\r\n")
    return int(head.split(b" ", 2)[1]), head, rest


def read_full_response(connection: socket.socket) -> tuple[int, bytes]:
    """Content-Length 본문이면 그 길이만큼, chunked 면 마지막 조각(0)까지 읽는다."""
    status, head, rest = read_head(connection)
    length_lines = [line for line in head.split(b"\r\n")[1:] if line.lower().startswith(b"content-length:")]
    if not length_lines:
        return status, read_until(connection, b"0\r\n\r\n", rest)
    length = int(length_lines[0].split(b":", 1)[1])
    while len(rest) < length:
        chunk = connection.recv(4096)
        assert chunk, f"본문이 다 오기 전에 닫혔다: {rest!r}"
        rest += chunk
    return status, rest[:length]


def read_first_body_bytes(connection: socket.socket, marker: bytes) -> tuple[int, bytes]:
    status, _, rest = read_head(connection)
    return status, read_until(connection, marker, rest)


def stdout_lines_of(caplog, trace_id: str) -> list[tuple[str, str]]:
    return [(record.levelname, record.getMessage()) for record in caplog.records
            if record.name == "wrapper" and record.getMessage().startswith(f"{trace_id}:")]


def wait_for(condition) -> bool:
    deadline = time.time() + GUARD_SECONDS
    while time.time() < deadline:
        if condition():
            return True
        time.sleep(0.01)
    return False


def chat_body(request_id: str, content: str = "hi") -> dict:
    return {"request_id": request_id, "messages": [{"role": "user", "content": content}]}


MISMATCHED = {"X-Request-Id": HEADER_ID}
SAME = {"X-Request-Id": SAME_ID}
NDJSON = {"Accept": "application/x-ndjson"}

_settle_counter = 0


def settle(connections, port: int, sink: RecordingSink) -> None:
    """서버 루프가 앞의 요청들 뒤로 몇 바퀴 돌게 한다 — 새 요청 하나를 끝까지 보내고 그 줄이 sink 에 닿을 때까지."""
    global _settle_counter
    _settle_counter += 1
    settle_id = f"settle-{_settle_counter}"
    connection = send_request(connections, port, "/rewrite", {"request_id": settle_id, "query": "q"},
                              {"X-Request-Id": settle_id})
    status, _ = read_full_response(connection)
    assert status in (200, 503)                                          # 슬롯이 차 있으면 busy — 그 줄도 sink 로 간다
    assert wait_for(lambda: any(line.startswith(f"{settle_id}:") for line in sink.lines()))


def saturate(connections, port: int) -> None:
    """생성 슬롯 둘을 끝나지 않는 채팅(머리글 없음 · 경고 없음)으로 채운다."""
    for holder_id in ("hold-1", "hold-2"):
        holder = send_request(connections, port, "/chat", chat_body(holder_id, HOLD_CONTENT), NDJSON)
        read_first_body_bytes(holder, b'"token"')


def run_to_end(connections, port: int, path_kind: str, headers: dict, body_id: str) -> int:
    """요청 하나를 응답 끝까지 보내고 상태 코드를 돌려준다."""
    if path_kind.startswith("rewrite"):
        connection = send_request(connections, port, "/rewrite", {"request_id": body_id, "query": "q"}, headers)
    elif path_kind.startswith("chat_text"):
        connection = send_request(connections, port, "/chat", chat_body(body_id), headers)
    else:
        connection = send_request(connections, port, "/chat", chat_body(body_id), {**headers, **NDJSON})
    status, _ = read_full_response(connection)
    return status


# --- 1: 경고 줄은 stdout 에만 — Redis 쪽은 받지 않고, 그 요청의 다른 줄은 받는다 ------------------------

@pytest.mark.parametrize("path_kind, other_lines", [
    ("rewrite", ["rewrite ok "]),
    ("chat_text", ["chat ok tokens~1"]),
    ("chat_ndjson", ["chat ok tokens~1"]),
])
def test_어긋난_요청의_경고_줄은_stdout_첫_줄로만_남고_Redis_로는_가지_않는다(live, caplog, path_kind, other_lines):
    launch, connections = live
    sink = RecordingSink()
    port, _ = launch(sink)

    assert run_to_end(connections, port, path_kind, MISMATCHED, BODY_ID) == 200
    settle(connections, port, sink)

    stdout = stdout_lines_of(caplog, HEADER_ID)
    assert stdout[0] == ("WARNING", WARNING_LINE)
    assert [line for _, line in stdout].count(WARNING_LINE) == 1
    assert [line for line in sink.lines() if WARNING_TEXT in line] == []          # Redis 로는 한 번도 가지 않는다
    sent_lines = [line for line in sink.lines() if line.startswith(f"{HEADER_ID}:")]
    assert sent_lines == [line for _, line in stdout[1:]]                       # 다른 줄은 추적의 ID 로 그대로 간다
    prefix = f"{HEADER_ID}:{SERVER_NAME}:"
    assert len(sent_lines) == len(other_lines)
    for line, expected_start in zip(sent_lines, other_lines):
        assert line.startswith(prefix + expected_start), line


# --- 2: Redis 쪽이 모든 줄을 붙잡아도 채팅의 첫 바이트가 나오고, 경고가 호출을 더하지 않는다 ----------------

@pytest.mark.parametrize("path_kind, marker", [
    ("chat_text", b"\r\na\r\n"),
    ("chat_ndjson", b'{"type": "start"}'),
])
def test_Redis_쪽이_모든_줄을_붙잡아도_어긋난_채팅의_첫_바이트가_나온다(live, caplog, path_kind, marker):
    launch, connections = live
    sink = RecordingSink(hold_all=True)
    port, _ = launch(sink)

    headers = MISMATCHED if path_kind == "chat_text" else {**MISMATCHED, **NDJSON}
    connection = send_request(connections, port, "/chat", chat_body(BODY_ID), headers)
    status, _ = read_first_body_bytes(connection, marker)

    assert status == 200
    assert stdout_lines_of(caplog, HEADER_ID)[0] == ("WARNING", WARNING_LINE)
    assert [line for line in sink.lines() if WARNING_TEXT in line] == []


@pytest.mark.parametrize("path_kind", ["rewrite_ok", "rewrite_busy", "chat_text_ok", "chat_text_busy", "chat_ndjson_ok"])
def test_Redis_로_보내는_호출_수는_어긋난_요청과_같은_요청이_같다(live, path_kind):
    launch, connections = live
    sink = RecordingSink()
    port, _ = launch(sink)
    if path_kind.endswith("busy"):
        saturate(connections, port)
    expected_status = 503 if path_kind.endswith("busy") else 200

    assert run_to_end(connections, port, path_kind, SAME, SAME_ID) == expected_status
    assert run_to_end(connections, port, path_kind, MISMATCHED, BODY_ID) == expected_status
    settle(connections, port, sink)

    same_calls = [line for line in sink.lines() if line.startswith(f"{SAME_ID}:")]
    mismatched_calls = [line for line in sink.lines() if line.startswith(f"{HEADER_ID}:")]
    assert same_calls, "어긋나지 않은 요청의 줄이 Redis 쪽에 하나도 없다"
    assert len(mismatched_calls) == len(same_calls), (mismatched_calls, same_calls)
    def message_kind(line: str) -> str:                                  # 걸린 시간(ms)만 빼고 같은 내용인가
        return re.sub(r"\d+ms", "<ms>", line.split(":", 2)[2])
    assert [message_kind(line) for line in mismatched_calls] == [message_kind(line) for line in same_calls]


# --- 3: 어긋나든 아니든 뒤에서 도는 일이 생기지 않는다 ------------------------------------------------

@pytest.mark.parametrize("headers, body_id", [(MISMATCHED, BODY_ID), (SAME, SAME_ID), ({}, BODY_ID)],
                         ids=["mismatched", "same", "absent"])
@pytest.mark.parametrize("path_kind", ["rewrite", "chat_text"])
def test_요청이_wrapper_코드의_태스크를_새로_만들지_않는다(live, caplog, path_kind, headers, body_id):
    launch, connections = live
    sink = RecordingSink()
    port, watcher = launch(sink)

    assert run_to_end(connections, port, path_kind, headers, body_id) == 200
    settle(connections, port, sink)

    assert watcher.count() == 0, "요청에서 wrapper 코드의 태스크가 만들어졌다"
