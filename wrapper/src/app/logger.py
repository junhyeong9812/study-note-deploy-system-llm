"""로그 규약 — `requestId:server-name:message`. (root docs/logging.md 정본)

서버 로그(stdout)에 항상 남기고, 같은 라인을 Redis Stream(XADD)으로도 전송해
중앙 수집이 가능하게 한다. **전송 실패는 요청 처리를 절대 방해하지 않는다**
(짧은 타임아웃 + 30초 백오프 + 예외 전량 흡수). requestId 는 머리글 `X-Request-Id` 가 정본이다(정하는 차례 = `request_id.py`).
"""
import asyncio
import logging
import os
import time

SERVER_NAME = os.environ.get("SERVER_NAME", "llm-wrapper")
LOG_REDIS_URL = os.environ.get("LOG_REDIS_URL", "")   # 비우면 서버 로그만 (배포 .env에서 지정)
LOG_STREAM = os.environ.get("LOG_STREAM", "logs")
_REDIS_BACKOFF_SECONDS = 30.0
_STREAM_MAXLEN = 10_000

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
_server_logger = logging.getLogger("wrapper")


def format_line(request_id: str, message: str) -> str:
    return f"{request_id}:{SERVER_NAME}:{message}"


class _RedisSink:
    def __init__(self) -> None:
        self._client = None
        self._disabled_until = 0.0

    async def send(self, level: str, line: str) -> None:
        if not LOG_REDIS_URL or time.monotonic() < self._disabled_until:
            return
        try:
            if self._client is None:
                import redis.asyncio as redis_async
                self._client = redis_async.from_url(
                    LOG_REDIS_URL, socket_connect_timeout=0.3, socket_timeout=0.3
                )
            await self._client.xadd(
                LOG_STREAM,
                {"level": level, "line": line},
                maxlen=_STREAM_MAXLEN,
                approximate=True,
            )
        except Exception:  # noqa: BLE001 — 로그 전송은 어떤 예외도 밖으로 내보내지 않는다
            self._disabled_until = time.monotonic() + _REDIS_BACKOFF_SECONDS


_sink = _RedisSink()


def _write_server_log(request_id: str, message: str, level: str) -> str:
    line = format_line(request_id, message)
    log_method = getattr(_server_logger, level if level in ("info", "warning", "error") else "info")
    log_method(line)
    return line


async def log(request_id: str, message: str, level: str = "info") -> None:
    """성공·실패 모두 기록한다 — 성공 경로도 반드시 호출할 것 (규약)."""
    line = _write_server_log(request_id, message, level)
    await _sink.send(level, line)


# 뒤에서 보내는 중인 일의 참조 — 끝나기 전에 가비지 수집으로 사라지지 않게 잡아 두고, 끝나면 놓는다
_background_sends: set[asyncio.Task] = set()


async def _send_ignoring_errors(level: str, line: str) -> None:
    try:
        await _sink.send(level, line)     # 보낼 때 모듈의 _sink 를 읽는다
    except Exception:  # noqa: BLE001 — 뒤에서 보내는 일의 예외는 아무도 꺼내 보지 않으므로 여기서 삼킨다
        pass


def log_and_send_in_background(request_id: str, message: str, level: str = "info") -> None:
    """서버 로그에는 바로 남기고, Redis 로 보내는 것은 요청이 기다리지 않는 뒤의 일(호출마다 하나)로 한다.
    단순화: 서버가 꺼질 때 아직 보내지 못한 줄은 Redis 에 닿지 않는다(서버 로그에는 남는다), 잃으면 안 되는 줄이 이 길을 쓰게 될 때 종료 시 기다리기를 더한다."""
    line = _write_server_log(request_id, message, level)
    task = asyncio.get_running_loop().create_task(_send_ignoring_errors(level, line))
    _background_sends.add(task)
    task.add_done_callback(_background_sends.discard)
