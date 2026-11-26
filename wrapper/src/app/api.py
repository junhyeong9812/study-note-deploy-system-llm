"""라우터 — HTTP 관심사만. 도메인 오류를 계약된 상태코드(503·422)로 번역한다. (design D2·D3)"""
import asyncio
import json
import time
from contextlib import aclosing, suppress

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from fastapi.responses import StreamingResponse

from app.domain.envelope import SuccessEnvelope, fail, ok
from app.logger import log, write_server_log
from app.request_id import resolve_trace_id
from app.usecase import chat, rewrite
from app.validate import SchemaViolation

router = APIRouter()


def trace_id_of(request: Request, body_request_id: str) -> str:
    """그 요청의 추적의 ID 를 정하고, 머리글과 본문이 어긋나면 경고 한 줄을 그 요청의 첫 줄로 남긴다."""
    trace_id, warning = resolve_trace_id(request.headers.get("x-request-id"), body_request_id)
    if warning is not None:
        write_server_log(trace_id, warning, "warning")   # 서버 로그에만 — Redis 를 기다리거나 전송의 줄을 늘리지 않게
    return trace_id


class RewriteIn(BaseModel):
    model_config = ConfigDict(extra="forbid")   # 계약 밖 필드 거부 — D2 입력 계약 강제

    request_id: str = Field(min_length=1, max_length=64)   # 옛 backend 호환 — 추적의 ID 는 머리글이 정본
    query: str = Field(min_length=1, max_length=300)


@router.post("/rewrite", response_model=SuccessEnvelope)
async def post_rewrite(body: RewriteIn, request: Request):
    trace_id = trace_id_of(request, body.request_id)
    state = request.app.state
    started = time.monotonic()

    def elapsed_ms() -> int:
        return int((time.monotonic() - started) * 1000)

    try:
        result = await rewrite.run(
            trace_id, body.query,
            client=state.client, sem=state.sem,
            model=state.model, timeout=state.rewrite_timeout,
        )
        await log(trace_id, f"rewrite ok {elapsed_ms()}ms")   # 성공도 기록 (규약)
        return ok(result.model_dump())
    except rewrite.Busy:
        await log(trace_id, "rewrite rejected: busy", "warning")
        return JSONResponse(fail("busy", retry_after=2), status_code=503,
                            headers={"Retry-After": "2"})
    except rewrite.Timeout:
        await log(trace_id, f"rewrite timeout {elapsed_ms()}ms", "error")
        return JSONResponse(fail("upstream_timeout"), status_code=503)
    except rewrite.Upstream as upstream_error:
        await log(trace_id, f"rewrite upstream error: {str(upstream_error)[:200]}", "error")
        return JSONResponse(fail("upstream", detail=str(upstream_error)[:200]),
                            status_code=503)
    except SchemaViolation as violation:
        await log(trace_id, f"rewrite schema violation: {violation.last_error}", "error")
        return JSONResponse(fail("schema_violation", detail=violation.last_error),
                            status_code=422)



class ChatMessage(BaseModel):
    model_config = ConfigDict(extra="forbid")
    role: str = Field(pattern="^(system|user|assistant)$")
    content: str = Field(min_length=1, max_length=20_000)


class ChatIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_id: str = Field(min_length=1, max_length=64)
    messages: list[ChatMessage] = Field(min_length=1, max_length=40)


NDJSON = "application/x-ndjson"


DISCONNECT_POLL_S = 0.5


async def _client_disconnected(request: Request) -> None:
    """상대가 연결을 끊을 때까지 기다린다.
    uvicorn은 끊긴 연결에 쓰는 것을 조용히 무시하므로(쓰기 실패로는 알 수 없다) 직접 확인한다."""
    while not await request.is_disconnected():
        await asyncio.sleep(DISCONNECT_POLL_S)


async def chat_event_lines(body: ChatIn, state, request: Request, trace_id: str):
    """이벤트 한 개 = JSON 한 줄. 대기·시작·오류를 로그로도 남긴다(대기 로그는 첫 순번만).
    상대(backend)가 연결을 끊으면 즉시 멈춘다 — 떠난 질문이 대기 자리·생성 슬롯을 쓰지 않게."""
    token_count = 0
    queued_logged = False
    disconnected = asyncio.ensure_future(_client_disconnected(request))
    try:
        # aclosing — 이 제너레이터가 닫히면 대기 자리·생성 슬롯 반납도 즉시 실행된다
        async with aclosing(chat.events(
            trace_id, [m.model_dump() for m in body.messages],
            client=state.client, queue=state.chat_queue, model=state.model,
        )) as chat_events:
            next_event = None
            try:
                while True:
                    next_event = asyncio.ensure_future(anext(chat_events))
                    await asyncio.wait({next_event, disconnected},
                                       return_when=asyncio.FIRST_COMPLETED)
                    if disconnected.done():      # 이벤트가 동시에 도착했어도 떠난 상대에겐 보내지 않는다
                        await log(trace_id, "chat client gone", "warning")
                        return
                    try:
                        event = next_event.result()
                    except StopAsyncIteration:
                        return
                    kind = event["type"]
                    if kind == "queued" and not queued_logged:
                        queued_logged = True
                        await log(trace_id, f"chat queued position={event['position']}")
                    elif kind == "token":
                        token_count += 1
                    elif kind == "error":
                        await log(trace_id, f"chat error: {event['code']}",
                                  "error" if event["code"] == "upstream" else "warning")
                    elif kind == "done":
                        await log(trace_id, f"chat ok tokens~{token_count}")
                    elif kind == "retry":
                        await log(trace_id, "chat handed off: draining", "warning")
                    yield json.dumps(event, ensure_ascii=False) + "\n"
            finally:
                # 어떤 경로로 나가든(이탈·이 태스크의 취소·예외) 기다리던 이벤트 태스크를 먼저 끝낸다 —
                # 살아 있는 채로 chat_events를 닫으면 닫기가 실패해 자리·슬롯 반납이 미뤄진다.
                # 취소가 대기·생성 지점에 들어가 정리(finally)가 돈다.
                if next_event is not None:
                    next_event.cancel()
                    with suppress(asyncio.CancelledError, StopAsyncIteration, Exception):
                        await next_event
    finally:
        disconnected.cancel()


@router.post("/admin/drain")
async def post_drain(request: Request):
    """정리 시작(무중단 배포) — ci-cd agent 가 전환 뒤 구 버전의 로컬 포트로 부른다.
    전환용 nginx 는 /admin/ 을 밖으로 넘기지 않는다."""
    waiting = request.app.state.chat_queue.drain()
    await log("drain", f"drain started: {waiting} waiting will be sent to the new server", "warning")
    return ok({"waiting": waiting})


@router.post("/chat")
async def post_chat(body: ChatIn, request: Request):
    """채팅 스트리밍 — 두 형식.
    Accept: application/x-ndjson → 이벤트 줄(queued·start·token·error·done), 포화면 줄을 세운다.
    그 외 → text/plain 청크(봉투 없음), 포화면 즉시 503 봉투(구 계약)."""
    trace_id = trace_id_of(request, body.request_id)
    state = request.app.state
    if NDJSON in request.headers.get("accept", ""):
        return StreamingResponse(
            chat_event_lines(body, state, request, trace_id), media_type=NDJSON,
            headers={"X-Accel-Buffering": "no", "Cache-Control": "no-store"})
    if state.sem.locked():
        await log(trace_id, "chat rejected: busy", "warning")
        return JSONResponse(fail("busy", retry_after=2), status_code=503,
                            headers={"Retry-After": "2"})

    async def token_stream():
        count = 0
        try:
            async for token in chat.stream(
                trace_id, [m.model_dump() for m in body.messages],
                client=state.client, sem=state.sem, model=state.model,
            ):
                count += 1
                yield token
            await log(trace_id, f"chat ok tokens~{count}")
        except Exception as error:                       # 스트림 도중 오류 — 로그만 (연결은 끊김)
            await log(trace_id, f"chat stream error: {type(error).__name__}", "error")

    return StreamingResponse(token_stream(), media_type="text/plain; charset=utf-8")


def ollama_unreachable(model: str, took_ms: int | None, detail: str) -> JSONResponse:
    return JSONResponse({"status": "ollama_unreachable", "model": model,
                         "components": {"ollama": {"status": "DOWN", "took_ms": took_ms, "detail": detail}}},
                        status_code=503)


@router.get("/health")
async def health(request: Request):
    """Ollama 를 한 번 확인한다. 최상위 status · model · 상태 코드는 Docker healthcheck · 감시 · 배포가 읽는다.
    components.ollama 의 detail 은 고정 낱말뿐 — 예외의 글 · 주소 · 응답의 내용을 싣지 않는다."""
    state = request.app.state
    started = time.monotonic()
    try:
        response = await state.client.get("/api/tags", timeout=2)
    except httpx.TimeoutException:
        await log("health", "ollama unreachable or invalid response", "warning")
        return ollama_unreachable(state.model, None, "timeout")
    except httpx.HTTPError:                              # 응답을 받지 못한 전송 오류
        await log("health", "ollama unreachable or invalid response", "warning")
        return ollama_unreachable(state.model, None, "unreachable")
    took_ms = int((time.monotonic() - started) * 1000)   # 응답을 받은 때 — 아래가 실패해도 정수
    try:
        response.raise_for_status()
        tags = response.json()
        if not isinstance(tags, dict):                   # 맨 위가 객체가 아니면 .get 이 없다
            raise TypeError("tags is not an object")
        model_names = [model["name"] for model in tags.get("models", [])]
        if not all(isinstance(name, str) for name in model_names):
            raise TypeError("model name is not text")
    except (httpx.HTTPError, ValueError, KeyError, TypeError, RecursionError):   # RecursionError = 깊이 중첩된 JSON
        await log("health", "ollama unreachable or invalid response", "warning")
        return ollama_unreachable(state.model, took_ms, "invalid_response")
    model_present = any(
        name == state.model or name.startswith(state.model + ":")
        for name in model_names
    )
    if not model_present:
        await log("health", f"model missing: {state.model}", "warning")
        return JSONResponse({"status": "model_missing", "model": state.model,
                             "components": {"ollama": {"status": "UP", "took_ms": took_ms,
                                                       "detail": "model_missing"}}},
                            status_code=503)
    return {"status": "ok", "model": state.model,
            "components": {"ollama": {"status": "UP", "took_ms": took_ms}}}
