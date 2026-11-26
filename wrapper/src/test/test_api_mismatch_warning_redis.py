"""머리글과 본문이 어긋날 때의 경고 한 줄 — Redis 로 보내는 것이 요청의 진행을 붙잡지 않는다.

경고 줄은 그 요청의 stdout 첫 줄로 바로 남고, Redis 로 보내는 것은 뒤에서 한다:
보내기가 끝나지 않아도 응답 · 스트림의 첫 바이트 · busy 판정 · 대기열 진입이 나온다.
풀어 주면 그 줄이 Redis 에 한 번 닿고, 보내기가 실패해도 요청은 그대로 끝나며 아무것도 남지 않는다.

실제 uvicorn 에 소켓으로 붙는다 — 첫 바이트가 언제 나오는지는 서버를 거쳐야 보인다.
Redis 쪽은 `app.logger._sink`(Redis 로 보내는 유일한 길)를 가짜로 바꿔 끼운다. 가짜는 경고 줄의
보내기를 테스트가 풀어 줄 때까지 끝내지 않는다(시간이 아니라 future 로 붙잡는다)."""
import asyncio
import gc
import json
import logging
import socket
import threading
import time
import weakref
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
WARNING_LINE = f"{HEADER_ID}:{SERVER_NAME}:request id mismatch: header=ok body={BODY_ID}"
SOURCE_ROOT = Path(app_package.__file__).resolve().parents[1]   # wrapper/src — app 과 test 의 코드
GUARD_SECONDS = 5.0      # 실패했을 때 멈춰 서지 않게 하는 상한일 뿐 — 판정은 이벤트로 한다


class HoldingSink:
    """`_RedisSink` 자리의 가짜. 경고 줄은 풀어 줄 때까지(또는 영영) 끝내지 않는다. 다른 줄은 바로 받는다."""

    def __init__(self, raise_on_warning: bool = False):
        self.raise_on_warning = raise_on_warning
        self.lock = threading.Lock()
        self.held: list[tuple[asyncio.AbstractEventLoop, asyncio.Future]] = []
        self.delivered: list[tuple[str, str]] = []
        self.raised = 0
        self.released = False

    @staticmethod
    def is_warning(line: str) -> bool:
        return "request id mismatch" in line

    async def send(self, level: str, line: str) -> None:
        if self.is_warning(line):
            if self.raise_on_warning:
                with self.lock:
                    self.raised += 1
                raise ConnectionError("redis down")
            loop = asyncio.get_running_loop()
            future = loop.create_future()
            with self.lock:
                if self.released:
                    future.set_result(None)
                else:
                    self.held.append((loop, future))
            await future
        with self.lock:
            self.delivered.append((level, line))

    def held_count(self) -> int:
        with self.lock:
            return len(self.held)

    def release_all(self) -> None:
        with self.lock:
            self.released = True
            held, self.held = self.held, []
        for loop, future in held:
            loop.call_soon_threadsafe(lambda target=future: target.done() or target.set_result(None))

    def delivered_lines(self) -> list[str]:
        with self.lock:
            return [line for _, line in self.delivered]


class TaskWatcher:
    """서버 루프에서 만들어지는 태스크 가운데 코루틴이 wrapper/src 의 코드인 것을 약한 참조로 모은다."""

    def __init__(self):
        self.lock = threading.Lock()
        self.tasks: list[weakref.ref] = []
        self.loop: asyncio.AbstractEventLoop | None = None

    def install(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop

        def factory(event_loop, coroutine, **keyword_arguments):
            task = asyncio.Task(coroutine, loop=event_loop, **keyword_arguments)
            code = getattr(coroutine, "cr_code", None) or getattr(coroutine, "ag_code", None)
            if code is not None and Path(code.co_filename).resolve().is_relative_to(SOURCE_ROOT):
                with self.lock:
                    self.tasks.append(weakref.ref(task))
            return task

        loop.set_task_factory(factory)

    def count(self) -> int:
        with self.lock:
            return len(self.tasks)

    def alive(self) -> list[asyncio.Task]:
        gc.collect()
        with self.lock:
            return [task for task in (reference() for reference in self.tasks) if task is not None]


def ollama_response(request: httpx.Request) -> httpx.Response:
    """rewrite(stream=False)에는 바로 답을, 채팅(stream=True)에는 첫 토큰 뒤 한참 멈추는 스트림을."""
    if json.loads(request.content).get("stream") is False:
        return httpx.Response(200, json={"message": {"content": GOOD}})

    async def never_ending():
        yield b'{"message":{"content":"a"}}\n'
        await asyncio.sleep(60)
        yield b'{"done":true}\n'
    return httpx.Response(200, content=never_ending())


def start_server(monkeypatch, sink: HoldingSink):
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
    return port, server, thread, watcher


@pytest.fixture
def live(monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    servers = []
    connections: list[socket.socket] = []

    def launch(sink: HoldingSink):
        port, server, thread, watcher = start_server(monkeypatch, sink)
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


def read_full_response(connection: socket.socket) -> tuple[int, bytes]:
    received = read_until(connection, b"\r\n\r\n")
    head, _, rest = received.partition(b"\r\n\r\n")
    status = int(head.split(b" ", 2)[1])
    length = next(int(line.split(b":", 1)[1]) for line in head.split(b"\r\n")[1:]
                  if line.lower().startswith(b"content-length:"))
    while len(rest) < length:
        chunk = connection.recv(4096)
        assert chunk, f"본문이 다 오기 전에 닫혔다: {rest!r}"
        rest += chunk
    return status, rest[:length]


def read_first_body_bytes(connection: socket.socket, marker: bytes) -> tuple[int, bytes]:
    received = read_until(connection, b"\r\n\r\n")
    head, _, rest = received.partition(b"\r\n\r\n")
    return int(head.split(b" ", 2)[1]), read_until(connection, marker, rest)


def stdout_lines(caplog) -> list[str]:
    return [record.getMessage() for record in caplog.records if record.name == "wrapper"]


def lines_of(caplog, trace_id: str) -> list[str]:
    return [line for line in stdout_lines(caplog) if line.startswith(f"{trace_id}:")]


def wait_for(condition) -> bool:
    deadline = time.time() + GUARD_SECONDS
    while time.time() < deadline:
        if condition():
            return True
        time.sleep(0.01)
    return False


def chat_body(request_id: str) -> dict:
    return {"request_id": request_id, "messages": [{"role": "user", "content": "hi"}]}


MISMATCHED = {"X-Request-Id": HEADER_ID}
NDJSON = {"Accept": "application/x-ndjson"}


def saturate(connections, port: int) -> None:
    """생성 슬롯 둘을 머리글 없는(경고 없는) 채팅으로 채운다."""
    for holder_id in ("hold-1", "hold-2"):
        holder = send_request(connections, port, "/chat", chat_body(holder_id), NDJSON)
        read_first_body_bytes(holder, b'"token"')


# --- 1 · 3: 보내기가 붙잡혀도 응답 · 첫 바이트가 나오고, 풀면 Redis 에 한 번 닿는다 --------------------

def reach_first_output(connections, port: int, path_kind: str) -> None:
    if path_kind == "rewrite":
        connection = send_request(connections, port, "/rewrite", {"request_id": BODY_ID, "query": "q"}, MISMATCHED)
        status, body = read_full_response(connection)
        assert status == 200 and json.loads(body)["success"] is True
    elif path_kind == "chat_text":
        connection = send_request(connections, port, "/chat", chat_body(BODY_ID), MISMATCHED)
        status, received = read_first_body_bytes(connection, b"\r\na\r\n")      # 첫 조각 "a"
        assert status == 200
    else:
        connection = send_request(connections, port, "/chat", chat_body(BODY_ID), {**MISMATCHED, **NDJSON})
        status, received = read_first_body_bytes(connection, b'{"type": "start"}')
        assert status == 200


@pytest.mark.parametrize("path_kind", ["rewrite", "chat_text", "chat_ndjson"])
def test_경고의_Redis_보내기가_붙잡혀_있어도_응답과_첫_바이트가_나오고_stdout_첫_줄은_이미_경고다(live, caplog, path_kind):
    launch, connections = live
    sink = HoldingSink()
    port, _ = launch(sink)

    reach_first_output(connections, port, path_kind)

    assert lines_of(caplog, HEADER_ID)[0] == WARNING_LINE             # stdout 에는 바로, 그 요청의 첫 줄로
    assert wait_for(lambda: sink.held_count() == 1)                   # 보내기는 뒤에서 시작해 붙잡혀 있다
    assert WARNING_LINE not in sink.delivered_lines()


@pytest.mark.parametrize("path_kind", ["rewrite", "chat_text", "chat_ndjson"])
def test_붙잡힌_경고를_풀면_stdout_의_그_줄이_Redis_에_한_번_닿는다(live, caplog, path_kind):
    launch, connections = live
    sink = HoldingSink()
    port, _ = launch(sink)
    reach_first_output(connections, port, path_kind)
    assert wait_for(lambda: sink.held_count() == 1)

    sink.release_all()

    assert wait_for(lambda: WARNING_LINE in sink.delivered_lines()), "뒤로 미룬 경고 줄이 Redis 에 닿지 않았다"
    time.sleep(0.05)                                                   # 두 번째로 닿는 줄이 있으면 보이게
    assert sink.delivered_lines().count(WARNING_LINE) == 1
    assert lines_of(caplog, HEADER_ID).count(WARNING_LINE) == 1         # stdout 에도 한 번
    delivered_level = next(level for level, line in sink.delivered if line == WARNING_LINE)
    assert delivered_level == "warning"


# --- 2: busy 판정 · 대기열 진입이 경고의 보내기를 기다리지 않는다 -----------------------------------

@pytest.mark.parametrize("path_kind", ["rewrite", "chat_text"])
def test_경고의_보내기가_붙잡혀_있어도_busy_503_이_바로_나온다(live, caplog, path_kind):
    launch, connections = live
    sink = HoldingSink()
    port, _ = launch(sink)
    saturate(connections, port)

    body = {"request_id": BODY_ID, "query": "q"} if path_kind == "rewrite" else chat_body(BODY_ID)
    connection = send_request(connections, port, "/" + ("rewrite" if path_kind == "rewrite" else "chat"),
                              body, MISMATCHED)
    status, response_body = read_full_response(connection)

    assert status == 503
    assert json.loads(response_body) == {"success": False, "error": {"code": "busy", "retry_after": 2}}
    assert lines_of(caplog, HEADER_ID)[0] == WARNING_LINE
    assert wait_for(lambda: sink.held_count() == 1)


def test_경고의_보내기가_붙잡혀_있어도_NDJSON_은_바로_줄을_선다(live, caplog):
    launch, connections = live
    sink = HoldingSink()
    port, _ = launch(sink)
    saturate(connections, port)

    connection = send_request(connections, port, "/chat", chat_body(BODY_ID), {**MISMATCHED, **NDJSON})
    status, _ = read_first_body_bytes(connection, b'"queued"')

    assert status == 200
    assert lines_of(caplog, HEADER_ID)[0] == WARNING_LINE
    assert wait_for(lambda: sink.held_count() == 1)


# --- 4: 보내기가 예외를 던져도 요청은 끝나고 아무 흔적도 남지 않는다 ----------------------------------

@pytest.mark.parametrize("path_kind", ["rewrite", "chat_text", "chat_ndjson"])
def test_경고의_보내기가_예외를_던져도_요청은_그대로_끝나고_흘린_예외가_없다(live, caplog, path_kind):
    launch, connections = live
    sink = HoldingSink(raise_on_warning=True)
    port, watcher = launch(sink)

    reach_first_output(connections, port, path_kind)
    for connection in connections:
        connection.close()
    connections.clear()

    assert wait_for(lambda: sink.raised == 1)
    assert lines_of(caplog, HEADER_ID)[0] == WARNING_LINE
    assert wait_for(lambda: not [task for task in watcher.alive() if not task.done()])
    gc.collect()                                                       # 꺼내 보지 않은 예외는 태스크가 사라질 때 기록된다
    leaked = [record.getMessage() for record in caplog.records
              if "never retrieved" in record.getMessage() or "Exception in callback" in record.getMessage()
              or record.name == "asyncio" and record.levelno >= logging.ERROR]
    assert leaked == []


# --- 5 · 6: 어긋나지 않은 요청에는 뒤의 일이 없고, 끝난 뒤 남는 것이 없다 -------------------------------

@pytest.mark.parametrize("headers", [{"X-Request-Id": BODY_ID}, {}], ids=["same", "absent"])
@pytest.mark.parametrize("path_kind", ["rewrite", "chat_text"])
def test_어긋나지_않은_요청에는_뒤에서_도는_일이_생기지_않는다(live, caplog, path_kind, headers):
    launch, connections = live
    sink = HoldingSink()
    port, watcher = launch(sink)

    if path_kind == "rewrite":
        connection = send_request(connections, port, "/rewrite", {"request_id": BODY_ID, "query": "q"}, headers)
        status, _ = read_full_response(connection)
        assert status == 200
    else:
        connection = send_request(connections, port, "/chat", chat_body(BODY_ID), headers)
        status, _ = read_first_body_bytes(connection, b"\r\na\r\n")
        assert status == 200

    assert [line for line in stdout_lines(caplog) if "request id mismatch" in line] == []
    assert watcher.count() == 0, "어긋나지 않은 요청에서 wrapper 코드의 태스크가 만들어졌다"


def test_어긋난_요청이_여럿_끝난_뒤_뒤에서_돌던_일이_남지_않는다(live, caplog):
    launch, connections = live
    sink = HoldingSink()
    port, watcher = launch(sink)
    request_count = 5

    for _ in range(request_count):
        connection = send_request(connections, port, "/rewrite", {"request_id": BODY_ID, "query": "q"}, MISMATCHED)
        status, _ = read_full_response(connection)
        assert status == 200
    assert wait_for(lambda: sink.held_count() == request_count)
    sink.release_all()
    assert wait_for(lambda: sink.delivered_lines().count(WARNING_LINE) == request_count)

    assert wait_for(lambda: watcher.alive() == []), f"끝난 뒤에도 남은 태스크: {watcher.alive()}"
