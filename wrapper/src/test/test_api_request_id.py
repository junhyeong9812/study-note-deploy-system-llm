"""머리글 `X-Request-Id` = 추적의 ID (통신 규약 1.2 · 1.4 #5 · 7.1 T2 llm).

/rewrite · /chat(text · NDJSON) 의 모든 로그 줄이 같은 추적의 ID 로 남는지, 머리글과 본문이 다를 때의
경고 한 줄, 응답과 Ollama 호출이 그대로인지를 HTTP 입구에서 본다. Ollama 는 respx 로 가짜를 쓴다.
로그는 `wrapper` 로거의 줄(`<ID>:<서버 이름>:<내용>`)을 잡아 본다."""
import asyncio
import json
import logging
import re
import socket
from contextlib import contextmanager

import httpx
import pytest
import respx
from fastapi.testclient import TestClient

from app.app import app
from app.logger import SERVER_NAME
from test_disconnect_live import live_server, read_until, wait_for  # noqa: F401 — live_server 는 fixture

OLLAMA = "http://ollama:11434"
GOOD = ('{"intent":"LSM 트리 검색","keywords":["LSM-Tree"],'
        '"expanded":["Log-Structured Merge"],"filters":{"topic":"cs","doc_kind":"summary"}}')
BAD = '{"intent":"x"}'
OLLAMA_CHAT_HI = b'{"message":{"content":"hi"}}\n{"done":true}\n'
GENERATED_FORM = re.compile(r"[0-9a-f]{32}")

HEADER_ID = "trace-h1"
BODY_ID = "body-b1"
MISMATCH_WARNING = f"request id mismatch: header=ok body={BODY_ID}"


@pytest.fixture
def client():
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture
def wrapper_log(caplog):
    caplog.set_level(logging.INFO, logger="wrapper")
    return caplog


def wrapper_lines(caplog) -> list[tuple[str, str]]:
    return [(record.levelname, record.getMessage()) for record in caplog.records if record.name == "wrapper"]


def messages_of(lines: list[tuple[str, str]], trace_id: str) -> list[str]:
    """모든 줄이 `<trace_id>:<서버 이름>:` 로 시작하는지 보고, 그 뒤의 내용을 차례대로 돌려준다."""
    prefix = f"{trace_id}:{SERVER_NAME}:"
    assert lines, "로그 줄이 하나도 없다"
    for _, line in lines:
        assert line.startswith(prefix), f"추적의 ID 로 남지 않은 줄: {line!r} (기대한 앞머리 {prefix!r})"
    return [line[len(prefix):] for _, line in lines]


def assert_messages_start_with(messages: list[str], expected_starts: list[str]) -> None:
    assert len(messages) == len(expected_starts), messages
    for message, expected_start in zip(messages, expected_starts):
        assert message.startswith(expected_start), (message, expected_start)


@contextmanager
def saturated(state):
    """생성 슬롯을 모두 잡아 둔다 — rewrite · text 채팅은 busy, NDJSON 채팅은 줄을 선다."""
    count = state.sem._value

    async def acquire_all():
        for _ in range(count):
            await state.sem.acquire()

    asyncio.run(acquire_all())
    try:
        yield
    finally:
        for _ in range(count):
            state.sem.release()


def chat_body(request_id: str) -> dict:
    return {"request_id": request_id, "messages": [{"role": "user", "content": "hi"}]}


# --- 머리글 모드: 다름 · 같음 · 없음 -----------------------------------------------------------

HEADER_MODES = {
    # 모드: (보낼 머리글, 본문 request_id, 로그의 ID, 첫 줄의 경고 또는 None)
    "differs": ({"X-Request-Id": HEADER_ID}, BODY_ID, HEADER_ID, MISMATCH_WARNING),
    "same": ({"X-Request-Id": HEADER_ID}, HEADER_ID, HEADER_ID, None),
    "absent": ({}, BODY_ID, BODY_ID, None),
}


def split_warning(lines, trace_id, expected_warning):
    """경고가 있으면 첫 줄이 그 경고(수준 WARNING)이고 뒤에는 더 없다. 경고가 없으면 mismatch 줄이 0."""
    messages = messages_of(lines, trace_id)
    mismatch_count = sum("request id mismatch" in message for message in messages)
    if expected_warning is None:
        assert mismatch_count == 0, messages
        return messages
    assert messages[0] == expected_warning, messages
    assert lines[0][0] == "WARNING"
    assert mismatch_count == 1, messages
    return messages[1:]


# --- /rewrite: 모든 갈래 ---------------------------------------------------------------------

def rewrite_scenario(name):
    """(Ollama 가짜를 거는 함수, 상태를 바꾸는 문맥, 기대 상태 코드, 기대 로그 내용의 앞머리)."""
    good = httpx.Response(200, json={"message": {"content": GOOD}})
    bad = httpx.Response(200, json={"message": {"content": BAD}})

    async def slow_response(request):
        await asyncio.sleep(0.5)
        return httpx.Response(200, json={"message": {"content": GOOD}})

    return {
        "ok": (lambda route: setattr(route, "side_effect", [good]), None, 200,
               ["rewrite ok "]),
        "retry_then_ok": (lambda route: setattr(route, "side_effect", [bad, good]), None, 200,
                          ["rewrite retry: schema violation feedback", "rewrite ok "]),
        "schema_violation": (lambda route: setattr(route, "side_effect", [bad, bad]), None, 422,
                             ["rewrite retry: schema violation feedback", "rewrite schema violation: "]),
        "upstream_error": (lambda route: setattr(route, "side_effect", httpx.ConnectError("down")), None, 503,
                           ["rewrite upstream error: "]),
        "timeout": (lambda route: setattr(route, "side_effect", slow_response), "short_budget", 503,
                    ["rewrite timeout "]),
        "busy": (lambda route: None, "saturated", 503,
                 ["rewrite rejected: busy"]),
    }[name]


@contextmanager
def rewrite_state(client, state_change):
    state = client.app.state
    if state_change == "saturated":
        with saturated(state):
            yield
    elif state_change == "short_budget":
        original_timeout = state.rewrite_timeout
        state.rewrite_timeout = 0.2
        try:
            yield
        finally:
            state.rewrite_timeout = original_timeout
    else:
        yield


REWRITE_SCENARIOS = ["ok", "retry_then_ok", "schema_violation", "upstream_error", "timeout", "busy"]


@pytest.mark.parametrize("mode", list(HEADER_MODES))
@pytest.mark.parametrize("scenario", REWRITE_SCENARIOS)
def test_rewrite_의_모든_로그_줄이_추적의_ID_로_남는다(client, wrapper_log, scenario, mode):
    headers, body_id, trace_id, expected_warning = HEADER_MODES[mode]
    arrange, state_change, expected_status, expected_starts = rewrite_scenario(scenario)
    with respx.mock(assert_all_called=False) as router:
        arrange(router.post(f"{OLLAMA}/api/chat"))
        with rewrite_state(client, state_change):
            response = client.post("/rewrite", headers=headers, json={"request_id": body_id, "query": "q"})
    assert response.status_code == expected_status
    messages = split_warning(wrapper_lines(wrapper_log), trace_id, expected_warning)
    assert_messages_start_with(messages, expected_starts)


# --- /chat text(구 계약): 성공 · busy · 스트림 오류 ------------------------------------------------

CHAT_TEXT_SCENARIOS = {
    "ok": (lambda route: setattr(route, "return_value", httpx.Response(200, content=OLLAMA_CHAT_HI)), False,
           ["chat ok tokens~1"]),
    "busy": (lambda route: None, True, ["chat rejected: busy"]),
    "stream_error": (lambda route: setattr(route, "side_effect", httpx.ConnectError("down")), False,
                     ["chat stream error: ConnectError"]),
}


@pytest.mark.parametrize("mode", list(HEADER_MODES))
@pytest.mark.parametrize("scenario", list(CHAT_TEXT_SCENARIOS))
def test_chat_text_의_모든_로그_줄이_추적의_ID_로_남는다(client, wrapper_log, scenario, mode):
    headers, body_id, trace_id, expected_warning = HEADER_MODES[mode]
    arrange, saturate, expected_starts = CHAT_TEXT_SCENARIOS[scenario]
    with respx.mock(assert_all_called=False) as router:
        arrange(router.post(f"{OLLAMA}/api/chat"))
        if saturate:
            with saturated(client.app.state):
                client.post("/chat", headers=headers, json=chat_body(body_id))
        else:
            client.post("/chat", headers=headers, json=chat_body(body_id))
    messages = split_warning(wrapper_lines(wrapper_log), trace_id, expected_warning)
    assert_messages_start_with(messages, expected_starts)


# --- /chat NDJSON: 성공 · upstream 오류 · 줄 가득 · 대기 뒤 시간 초과 · 교체 중 -------------------------

def ndjson_state(client, scenario):
    state = client.app.state

    @contextmanager
    def arranged():
        if scenario == "queue_full":
            state.chat_queue.max_waiting = 0
            with saturated(state):
                yield
        elif scenario == "queued_then_timeout":
            state.chat_queue.wait_timeout = 0.1
            state.chat_queue.heartbeat = 0.05
            with saturated(state):
                yield
        elif scenario == "handed_off":
            state.chat_queue.drain()
            yield
        else:
            yield
    return arranged()


CHAT_NDJSON_SCENARIOS = {
    "done": (lambda route: setattr(route, "return_value", httpx.Response(200, content=OLLAMA_CHAT_HI)),
             ["chat ok tokens~1"]),
    "upstream_error": (lambda route: setattr(route, "side_effect", httpx.ConnectError("down")),
                       ["chat error: upstream"]),
    "queue_full": (lambda route: None, ["chat error: queue_full"]),
    "queued_then_timeout": (lambda route: None, ["chat queued position=1", "chat error: queue_timeout"]),
    "handed_off": (lambda route: None, ["chat handed off: draining"]),
}


@pytest.mark.parametrize("mode", list(HEADER_MODES))
@pytest.mark.parametrize("scenario", list(CHAT_NDJSON_SCENARIOS))
def test_chat_ndjson_의_모든_로그_줄이_추적의_ID_로_남는다(client, wrapper_log, scenario, mode):
    headers, body_id, trace_id, expected_warning = HEADER_MODES[mode]
    arrange, expected_starts = CHAT_NDJSON_SCENARIOS[scenario]
    with respx.mock(assert_all_called=False) as router:
        arrange(router.post(f"{OLLAMA}/api/chat"))
        with ndjson_state(client, scenario):
            response = client.post("/chat", headers={**headers, "Accept": "application/x-ndjson"},
                                   json=chat_body(body_id))
    assert response.status_code == 200
    messages = split_warning(wrapper_lines(wrapper_log), trace_id, expected_warning)
    assert_messages_start_with(messages, expected_starts)


# --- /chat NDJSON: 대기 중 상대가 끊음(실제 서버 — 연결 끊김은 서버를 거쳐야 보인다) ---------------------

def open_chat_with_header(port: int, header_id: str | None, body_id: str) -> socket.socket:
    payload = json.dumps(chat_body(body_id)).encode()
    header_line = b"" if header_id is None else b"X-Request-Id: %s\r\n" % header_id.encode()
    connection = socket.create_connection(("127.0.0.1", port), timeout=5)
    connection.sendall(b"POST /chat HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\n"
                       b"Accept: application/x-ndjson\r\n" + header_line +
                       b"Content-Length: %d\r\n\r\n" % len(payload) + payload)
    return connection


def test_chat_ndjson_대기_중_끊긴_상대의_줄도_추적의_ID_로_남는다(live_server, wrapper_log):  # noqa: F811
    port = live_server
    queue = app.state.chat_queue
    first = open_chat_with_header(port, None, "hold-1")
    second = open_chat_with_header(port, None, "hold-2")
    read_until(first, b'"token"'); read_until(second, b'"token"')               # 포화
    waiter = open_chat_with_header(port, HEADER_ID, BODY_ID)
    read_until(waiter, b'"queued"')
    waiter.close()
    assert wait_for(lambda: queue.waiting_count == 0)
    assert wait_for(lambda: any("chat client gone" in line for _, line in wrapper_lines(wrapper_log)))
    first.close(); second.close()
    assert wait_for(lambda: queue.sem._value == 2)

    waiter_lines = [(level, line) for level, line in wrapper_lines(wrapper_log)
                    if not line.startswith(("hold-1:", "hold-2:"))]
    messages = split_warning(waiter_lines, HEADER_ID, MISMATCH_WARNING)
    assert_messages_start_with(messages, ["chat queued position=1", "chat client gone"])


# --- 머리글의 꼴 · 이름 ----------------------------------------------------------------------

@respx.mock
def test_머리글_이름은_대소문자를_가리지_않는다(client, wrapper_log):
    respx.post(f"{OLLAMA}/api/chat").mock(return_value=httpx.Response(200, json={"message": {"content": GOOD}}))
    client.post("/rewrite", headers={"x-REQUEST-id": HEADER_ID}, json={"request_id": HEADER_ID, "query": "q"})
    messages = split_warning(wrapper_lines(wrapper_log), HEADER_ID, None)
    assert_messages_start_with(messages, ["rewrite ok "])


@pytest.mark.parametrize("header_value", ["a:b", "bad id", "x" * 65, "a.b"])
@respx.mock
def test_머리글이_꼴에_틀리면_본문의_ID_를_쓰고_경고한다(client, wrapper_log, header_value):
    respx.post(f"{OLLAMA}/api/chat").mock(return_value=httpx.Response(200, json={"message": {"content": GOOD}}))
    response = client.post("/rewrite", headers={"X-Request-Id": header_value},
                           json={"request_id": BODY_ID, "query": "q"})
    assert response.status_code == 200
    messages = split_warning(wrapper_lines(wrapper_log), BODY_ID,
                             f"request id mismatch: header=invalid body={BODY_ID}")
    assert_messages_start_with(messages, ["rewrite ok "])
    assert all(header_value not in line for _, line in wrapper_lines(wrapper_log))   # 틀린 머리글은 싣지 않는다


@pytest.mark.parametrize("body_value", ["a:b", "a\nb", "a b", "req:llm-wrapper:forged"])
@respx.mock
def test_머리글이_없고_본문이_꼴에_틀리면_새_ID_로_남기고_본문의_글자를_싣지_않는다(client, wrapper_log, body_value):
    # 지금은 본문의 값이 그대로 `<ID>` 자리에 들어간다 — `:` · 줄바꿈 · 공백이 로그 한 줄의 꼴을 깬다
    respx.post(f"{OLLAMA}/api/chat").mock(return_value=httpx.Response(200, json={"message": {"content": GOOD}}))
    response = client.post("/rewrite", json={"request_id": body_value, "query": "q"})
    assert response.status_code == 200                                   # 본문 검증(길이만)은 그대로
    lines = wrapper_lines(wrapper_log)
    generated_ids = {line.split(":", 1)[0] for _, line in lines}
    assert len(generated_ids) == 1, lines
    trace_id = generated_ids.pop()
    assert GENERATED_FORM.fullmatch(trace_id), trace_id
    messages = split_warning(lines, trace_id, "request id mismatch: header=absent body=invalid")
    assert_messages_start_with(messages, ["rewrite ok "])
    assert all(body_value not in line for _, line in lines)


@respx.mock
def test_머리글이_꼴에_맞고_본문이_꼴에_틀리면_본문의_글자를_싣지_않는다(client, wrapper_log):
    respx.post(f"{OLLAMA}/api/chat").mock(return_value=httpx.Response(200, content=OLLAMA_CHAT_HI))
    client.post("/chat", headers={"X-Request-Id": HEADER_ID, "Accept": "application/x-ndjson"},
                json=chat_body("evil:value\nnext"))
    lines = wrapper_lines(wrapper_log)
    messages = split_warning(lines, HEADER_ID, "request id mismatch: header=ok body=invalid")
    assert_messages_start_with(messages, ["chat ok tokens~1"])
    assert all("evil" not in line for _, line in lines)


@respx.mock
def test_요청마다_새로_만든_ID_는_서로_다르다(client, wrapper_log):
    respx.post(f"{OLLAMA}/api/chat").mock(return_value=httpx.Response(200, json={"message": {"content": GOOD}}))
    client.post("/rewrite", json={"request_id": "a:b", "query": "q"})
    client.post("/rewrite", json={"request_id": "a:b", "query": "q"})
    trace_ids = [line.split(":", 1)[0] for _, line in wrapper_lines(wrapper_log)]
    assert len(trace_ids) == 4 and len(set(trace_ids)) == 2, trace_ids


# --- 응답 · Ollama 호출은 그대로 -------------------------------------------------------------

@respx.mock
def test_rewrite_응답은_머리글이_있어도_없을_때와_같고_ID_머리글을_내지_않는다(client):
    route = respx.post(f"{OLLAMA}/api/chat").mock(
        return_value=httpx.Response(200, json={"message": {"content": GOOD}}))
    without_header = client.post("/rewrite", json={"request_id": BODY_ID, "query": "q"})
    with_header = client.post("/rewrite", headers={"X-Request-Id": HEADER_ID},
                              json={"request_id": BODY_ID, "query": "q"})
    assert with_header.status_code == without_header.status_code == 200
    assert with_header.json() == without_header.json()
    assert "x-request-id" not in with_header.headers                     # 응답 머리글은 nginx 가 낸다
    for call in route.calls:                                               # Ollama 로는 싣지 않는다
        assert "x-request-id" not in call.request.headers
        assert "request_id" not in json.loads(call.request.content)


def test_busy_응답은_머리글이_있어도_그대로다(client):
    with saturated(client.app.state):
        response = client.post("/rewrite", headers={"X-Request-Id": HEADER_ID},
                               json={"request_id": BODY_ID, "query": "q"})
    assert response.status_code == 503
    assert response.json() == {"success": False, "error": {"code": "busy", "retry_after": 2}}
    assert response.headers["Retry-After"] == "2"
    assert "x-request-id" not in response.headers


@respx.mock
def test_chat_ndjson_응답은_머리글이_있어도_같고_Ollama_로는_싣지_않는다(client):
    route = respx.post(f"{OLLAMA}/api/chat").mock(return_value=httpx.Response(200, content=OLLAMA_CHAT_HI))
    response = client.post("/chat", headers={"X-Request-Id": HEADER_ID, "Accept": "application/x-ndjson"},
                           json=chat_body(BODY_ID))
    assert response.status_code == 200
    assert [json.loads(line) for line in response.text.splitlines()] == [
        {"type": "start"}, {"type": "token", "text": "hi"}, {"type": "done"}]
    assert "x-request-id" not in response.headers
    assert "x-request-id" not in route.calls.last.request.headers
    assert "request_id" not in json.loads(route.calls.last.request.content)


@respx.mock
def test_chat_text_응답은_머리글이_있어도_같고_Ollama_로는_싣지_않는다(client):
    route = respx.post(f"{OLLAMA}/api/chat").mock(return_value=httpx.Response(200, content=OLLAMA_CHAT_HI))
    response = client.post("/chat", headers={"X-Request-Id": HEADER_ID}, json=chat_body(BODY_ID))
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    assert response.text == "hi"
    assert "x-request-id" not in response.headers
    assert "x-request-id" not in route.calls.last.request.headers


# --- request_id 가 없는 경로는 그대로 ----------------------------------------------------------

@respx.mock
def test_헬스의_로그는_머리글이_있어도_고정_낱말_health_로_남는다(client, wrapper_log):
    respx.get(f"{OLLAMA}/api/tags").mock(
        return_value=httpx.Response(200, json={"models": [{"name": "llama3:8b"}]}))
    response = client.get("/health", headers={"X-Request-Id": HEADER_ID})
    assert response.status_code == 503
    assert response.json()["status"] == "model_missing"
    assert "x-request-id" not in response.headers
    assert wrapper_lines(wrapper_log) == [("WARNING", f"health:{SERVER_NAME}:model missing: qwen3:8b")]


def test_정리_시작의_로그는_머리글이_있어도_고정_낱말_drain_으로_남는다(client, wrapper_log):
    response = client.post("/admin/drain", headers={"X-Request-Id": HEADER_ID})
    assert response.json() == {"success": True, "data": {"waiting": 0}}
    assert wrapper_lines(wrapper_log) == [
        ("WARNING", f"drain:{SERVER_NAME}:drain started: 0 waiting will be sent to the new server")]
