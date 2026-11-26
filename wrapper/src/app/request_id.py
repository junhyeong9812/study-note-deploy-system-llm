"""추적의 ID 를 정하는 한 곳 — 머리글 `X-Request-Id` 가 정본, 본문 `request_id` 는 옛 backend 호환.
(통신 규약 1.2 — 꼴 `^[A-Za-z0-9_-]{1,64}$`)

- 머리글이 꼴에 맞으면 그 값. 아니면 본문이 꼴에 맞을 때 본문. 둘 다 못 쓰면 16진수 소문자 32자를 새로 만든다.
- 경고: 머리글이 꼴에 맞고 본문과 같을 때, 머리글이 없고 본문이 꼴에 맞을 때만 경고가 없다.
  그 밖에는 `request id mismatch: header=<ok|invalid|absent> body=<본문 값|invalid>` 한 줄
  (본문 값은 꼴에 맞을 때만 그대로 적는다 — 바깥의 글자를 로그에 싣지 않는다).
"""


def resolve_trace_id(header_value: str | None, body_value: str) -> tuple[str, str | None]:
    """(추적의 ID, 경고 한 줄의 내용 또는 None). header_value 는 머리글이 없으면 None."""
    raise NotImplementedError
