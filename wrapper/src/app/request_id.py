"""추적의 ID 를 정하는 한 곳 — 머리글 `X-Request-Id` 가 정본, 본문 `request_id` 는 옛 backend 호환.
(통신 규약 1.2 — 꼴 `^[A-Za-z0-9_-]{1,64}$`)

- 머리글이 꼴에 맞으면 그 값. 아니면 본문이 꼴에 맞을 때 본문. 둘 다 못 쓰면 16진수 소문자 32자를 새로 만든다.
- 경고: 머리글이 꼴에 맞고 본문과 같을 때, 머리글이 없고 본문이 꼴에 맞을 때만 경고가 없다.
  그 밖에는 `request id mismatch: header=<ok|invalid|absent> body=<본문 값|invalid>` 한 줄
  (본문 값은 꼴에 맞을 때만 그대로 적는다 — 바깥의 글자를 로그에 싣지 않는다).
"""
import re
import uuid

# fullmatch 로만 쓴다 — `$` 는 끝의 줄바꿈 앞에서도 맞고, `\w` 는 전각 · 악센트 글자도 받는다
TRACE_ID_FORM = re.compile(r"[A-Za-z0-9_-]{1,64}")


def resolve_trace_id(header_value: str | None, body_value: str) -> tuple[str, str | None]:
    """(추적의 ID, 경고 한 줄의 내용 또는 None). header_value 는 머리글이 없으면 None."""
    header_ok = header_value is not None and TRACE_ID_FORM.fullmatch(header_value) is not None
    body_ok = TRACE_ID_FORM.fullmatch(body_value) is not None
    if header_ok:
        trace_id = header_value
    elif body_ok:
        trace_id = body_value
    else:
        trace_id = uuid.uuid4().hex
    if (header_ok and header_value == body_value) or (header_value is None and body_ok):
        return trace_id, None
    header_state = "ok" if header_ok else ("absent" if header_value is None else "invalid")
    body_state = body_value if body_ok else "invalid"
    return trace_id, f"request id mismatch: header={header_state} body={body_state}"
