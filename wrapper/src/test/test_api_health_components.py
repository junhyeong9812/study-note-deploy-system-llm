"""GET /health 의 의존 칸 — `components: {"ollama": {"status", "took_ms", "detail"?}}` (⑬ T9b).

통신 지도가 여러 서비스의 의존 상태를 한 꼴로 읽는다. 칸을 더하는 것이라 지금 읽는 쪽
(Docker healthcheck · 알림 서버의 감시 · 배포의 헬스 확인)이 보는 최상위 `status` · `model` · 상태 코드는 그대로다.

- `took_ms`: 그 확인(Ollama `/api/tags` 한 번)의 걸린 시간, 단조 시계 · 정수 ms. 응답을 받지 못하면 `null`(규약 4.3).
- 응답을 받았고 모델이 있으면 UP. 모델이 없어도 연결은 됐으므로 UP 이고 `detail` 은 `model_missing`.
- 응답을 받지 못함: DOWN · `took_ms` null · `detail` 은 `timeout` 또는 `unreachable`.
- 응답은 받았으나 쓸 수 없음(4xx · 5xx · 깨진 JSON · 예상 밖의 꼴): DOWN · `took_ms` 정수 · `detail` 은 `invalid_response`.
- `detail` 은 고정 낱말뿐 — 예외의 글 · 주소 · 모델 목록 · 응답의 내용을 싣지 않는다.
Ollama 는 respx 로 가짜를 쓴다."""
import asyncio

import httpx
import pytest
import respx
from fastapi.testclient import TestClient

from app.app import app

OLLAMA = "http://ollama:11434"
MODEL = "qwen3:8b"
DELAY_SECONDS = 0.15
DELAY_LOWER_MS = 140         # 단조 시계로 잰 150ms 지연 — 느슨한 아래 경계
DELAY_UPPER_MS = 1500        # 느슨한 위 경계(느린 CI 를 견딘다)
LEAK_MARK = "SECRET-192.0.2.7"   # 예외의 글 · 응답의 내용에 심어 두고 본문에 새는지 본다


@pytest.fixture
def client():
    with TestClient(app) as test_client:
        yield test_client


def delayed(response: httpx.Response):
    async def respond(request):
        await asyncio.sleep(DELAY_SECONDS)
        return response
    return respond


def raising(error: Exception):
    def respond(request):
        raise error
    return respond


def tags(*names: str) -> httpx.Response:
    return httpx.Response(200, json={"models": [{"name": name} for name in names]})


def assert_took_ms_near_delay(took_ms) -> None:
    assert type(took_ms) is int, took_ms                     # bool · float 가 아닌 정수
    assert DELAY_LOWER_MS <= took_ms <= DELAY_UPPER_MS, took_ms


def assert_top_level_unchanged(response: httpx.Response, status_code: int, status: str) -> dict:
    """지금 읽는 쪽이 보는 것: 상태 코드 · 최상위 status · model. 봉투가 없고 칸은 셋뿐이다."""
    assert response.status_code == status_code
    body = response.json()
    assert set(body) == {"status", "model", "components"}, body
    assert body["status"] == status
    assert body["model"] == MODEL
    assert set(body["components"]) == {"ollama"}, body["components"]
    return body["components"]["ollama"]


# --- UP ------------------------------------------------------------------------------------

@respx.mock
def test_Ollama_가_답하고_모델이_있으면_UP_이고_took_ms_는_그_확인의_걸린_시간이다(client):
    respx.get(f"{OLLAMA}/api/tags").mock(side_effect=delayed(tags("llama3:8b", MODEL)))
    ollama = assert_top_level_unchanged(client.get("/health"), 200, "ok")
    assert set(ollama) == {"status", "took_ms"}, ollama        # detail 칸이 없다
    assert ollama["status"] == "UP"
    assert_took_ms_near_delay(ollama["took_ms"])


@respx.mock
def test_모델_이름의_꼬리표가_다르면_있는_것으로_본다_지금과_같이(client):
    respx.get(f"{OLLAMA}/api/tags").mock(return_value=tags("qwen3:8b-q4"))
    client.app.state.model = "qwen3"
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["components"]["ollama"]["status"] == "UP"


@respx.mock
def test_Ollama_가_답했으나_모델이_없으면_연결은_UP_이고_detail_은_model_missing_이다(client):
    respx.get(f"{OLLAMA}/api/tags").mock(side_effect=delayed(tags(f"llama3-{LEAK_MARK}")))
    response = client.get("/health")
    ollama = assert_top_level_unchanged(response, 503, "model_missing")
    assert ollama["status"] == "UP"
    assert ollama["detail"] == "model_missing"
    assert_took_ms_near_delay(ollama["took_ms"])
    assert LEAK_MARK not in response.text                     # 모델 목록을 싣지 않는다


# --- DOWN: 응답을 받지 못함 -----------------------------------------------------------------------

@pytest.mark.parametrize("error", [
    httpx.ConnectTimeout(LEAK_MARK), httpx.ReadTimeout(LEAK_MARK),
    httpx.WriteTimeout(LEAK_MARK), httpx.PoolTimeout(LEAK_MARK),
], ids=lambda error: type(error).__name__)
@respx.mock
def test_시간_초과면_DOWN_이고_took_ms_는_null_이고_detail_은_timeout_이다(client, error):
    respx.get(f"{OLLAMA}/api/tags").mock(side_effect=raising(error))
    response = client.get("/health")
    ollama = assert_top_level_unchanged(response, 503, "ollama_unreachable")
    assert ollama == {"status": "DOWN", "took_ms": None, "detail": "timeout"}
    assert LEAK_MARK not in response.text


@pytest.mark.parametrize("error", [
    httpx.ConnectError(LEAK_MARK), httpx.ReadError(LEAK_MARK),
    httpx.RemoteProtocolError(LEAK_MARK), httpx.UnsupportedProtocol(LEAK_MARK),
], ids=lambda error: type(error).__name__)
@respx.mock
def test_닿지_않으면_DOWN_이고_took_ms_는_null_이고_detail_은_unreachable_이다(client, error):
    respx.get(f"{OLLAMA}/api/tags").mock(side_effect=raising(error))
    response = client.get("/health")
    ollama = assert_top_level_unchanged(response, 503, "ollama_unreachable")
    assert ollama == {"status": "DOWN", "took_ms": None, "detail": "unreachable"}
    assert LEAK_MARK not in response.text


# --- DOWN: 응답은 받았으나 쓸 수 없음 --------------------------------------------------------------

INVALID_RESPONSES = {
    "status_500": httpx.Response(500, text=LEAK_MARK),
    "status_503": httpx.Response(503, json={"error": LEAK_MARK}),
    "status_404": httpx.Response(404, text=LEAK_MARK),
    "not_json": httpx.Response(200, content=f"<html>{LEAK_MARK}</html>".encode()),
    "models_is_text": httpx.Response(200, json={"models": LEAK_MARK}),
    "models_is_null": httpx.Response(200, json={"models": None}),
    "model_without_name": httpx.Response(200, json={"models": [{"title": LEAK_MARK}]}),
}


@pytest.mark.parametrize("case", list(INVALID_RESPONSES))
@respx.mock
def test_응답은_받았으나_쓸_수_없으면_DOWN_이고_took_ms_는_정수이고_detail_은_invalid_response_다(client, case):
    respx.get(f"{OLLAMA}/api/tags").mock(side_effect=delayed(INVALID_RESPONSES[case]))
    response = client.get("/health")
    ollama = assert_top_level_unchanged(response, 503, "ollama_unreachable")
    assert set(ollama) == {"status", "took_ms", "detail"}
    assert ollama["status"] == "DOWN"
    assert ollama["detail"] == "invalid_response"
    assert_took_ms_near_delay(ollama["took_ms"])
    assert LEAK_MARK not in response.text


NESTING_DEPTH = 100_000      # 재귀 한도(기본 1000)를 확실히 넘는 깊이


@pytest.mark.parametrize("content", [
    b"[" * NESTING_DEPTH + b"]" * NESTING_DEPTH,
    b'{"models": ' + b"[" * NESTING_DEPTH + b"]" * NESTING_DEPTH + b"}",
], ids=["top_level", "inside_models"])
@respx.mock
def test_깊이_중첩된_JSON_도_500_이_아니라_503_과_invalid_response_다(client, content):
    # 해석이 RecursionError 를 낸다 — 형식 이상은 503 이라는 계약(L4)에 맞춘다
    respx.get(f"{OLLAMA}/api/tags").mock(return_value=httpx.Response(200, content=content))
    response = client.get("/health")
    ollama = assert_top_level_unchanged(response, 503, "ollama_unreachable")
    assert ollama["status"] == "DOWN" and ollama["detail"] == "invalid_response"
    assert type(ollama["took_ms"]) is int and ollama["took_ms"] >= 0


@pytest.mark.parametrize("payload", [[], None, "text", 3], ids=["list", "null", "text", "number"])
@respx.mock
def test_JSON_의_맨_위가_객체가_아니어도_500_이_아니라_503_과_invalid_response_다(client, payload):
    # 지금은 `.get` 이 AttributeError 를 내는데 잡지 않아 500 이 난다 — 형식 이상은 503 이라는 지금의 계약(L4)에 맞춘다
    respx.get(f"{OLLAMA}/api/tags").mock(return_value=httpx.Response(200, json=payload))
    response = client.get("/health")
    ollama = assert_top_level_unchanged(response, 503, "ollama_unreachable")
    assert ollama["status"] == "DOWN" and ollama["detail"] == "invalid_response"
    assert type(ollama["took_ms"]) is int and ollama["took_ms"] >= 0


# --- Ollama 를 부르는 방법은 그대로 ------------------------------------------------------------

HEALTH_CASES = {
    "ok": lambda: tags(MODEL),
    "model_missing": lambda: tags("llama3:8b"),
    "invalid_response": lambda: httpx.Response(500),
    "unreachable": lambda: httpx.ConnectError("down"),
    "timeout": lambda: httpx.ReadTimeout("slow"),
}


def mock_case(case: str):
    outcome = HEALTH_CASES[case]()
    route = respx.get(f"{OLLAMA}/api/tags")
    if isinstance(outcome, Exception):
        return route.mock(side_effect=raising(outcome))
    return route.mock(return_value=outcome)


@pytest.mark.parametrize("case", list(HEALTH_CASES))
@respx.mock
def test_헬스_한_번에_Ollama_를_한_번만_2초_기한으로_부르고_요청_ID_를_싣지_않는다(client, case):
    route = mock_case(case)
    client.get("/health", headers={"X-Request-Id": "trace-h1"})
    assert route.call_count == 1
    sent = route.calls.last.request
    assert sent.extensions["timeout"] == {"connect": 2, "read": 2, "write": 2, "pool": 2}
    assert "x-request-id" not in sent.headers


@pytest.mark.parametrize("case, expected_status_code, expected_status", [
    ("ok", 200, "ok"),
    ("model_missing", 503, "model_missing"),
    ("invalid_response", 503, "ollama_unreachable"),
    ("unreachable", 503, "ollama_unreachable"),
    ("timeout", 503, "ollama_unreachable"),
])
@respx.mock
def test_최상위_status_와_상태_코드는_지금과_같고_봉투를_씌우지_않는다(client, case, expected_status_code,
                                                         expected_status):
    mock_case(case)
    response = client.get("/health")
    assert response.status_code == expected_status_code
    body = response.json()
    assert body["status"] == expected_status and body["model"] == MODEL
    assert "success" not in body and "data" not in body and "error" not in body
    assert response.headers["content-type"].startswith("application/json")
    assert body["components"]["ollama"]["status"] in ("UP", "DOWN")


@respx.mock
def test_took_ms_는_요청마다_새로_잰다(client):
    call_number = 0

    async def fast_then_slow(request):
        nonlocal call_number
        call_number += 1
        if call_number == 2:
            await asyncio.sleep(DELAY_SECONDS)
        return tags(MODEL)

    respx.get(f"{OLLAMA}/api/tags").mock(side_effect=fast_then_slow)
    first = client.get("/health").json()["components"]["ollama"]["took_ms"]
    second = client.get("/health").json()["components"]["ollama"]["took_ms"]
    assert first < DELAY_LOWER_MS
    assert_took_ms_near_delay(second)
