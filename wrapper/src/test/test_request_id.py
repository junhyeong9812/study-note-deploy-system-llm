"""app/request_id.py 미러 — 추적의 ID 를 정하는 규칙 (통신 규약 1.2, 꼴 `^[A-Za-z0-9_-]{1,64}$`)."""
import re

import pytest

from app.request_id import resolve_trace_id

GENERATED_FORM = re.compile(r"[0-9a-f]{32}")

# 꼴에 맞지 않는 값 — 로그 한 줄의 구분자(:) · 줄바꿈 · 공백 · 그 밖의 글자 · 길이 경계
INVALID_VALUES = [
    "",
    "a:b",
    "abc\n",                # 끝의 줄바꿈 — `$` 가 줄바꿈 앞에서도 맞는 정규식 함정
    "a\nb",
    "a b",
    " abc",
    "a.b",
    "café",
    "ａｂｃ",                # 전각 글자 — \w 로 검사하면 통과해 버린다
    "x" * 65,
]


def test_머리글이_꼴에_맞고_본문과_같으면_머리글을_쓰고_경고가_없다():
    assert resolve_trace_id("req-3f9a0c1b-2d4", "req-3f9a0c1b-2d4") == ("req-3f9a0c1b-2d4", None)


def test_머리글이_꼴에_맞고_본문과_다르면_머리글을_쓰고_본문_값을_경고에_적는다():
    assert resolve_trace_id("trace_1", "body-1") == (
        "trace_1", "request id mismatch: header=ok body=body-1")


@pytest.mark.parametrize("body_value", INVALID_VALUES)
def test_머리글이_꼴에_맞고_본문이_꼴에_틀리면_머리글을_쓰고_본문은_invalid_로만_적는다(body_value):
    assert resolve_trace_id("trace_1", body_value) == (
        "trace_1", "request id mismatch: header=ok body=invalid")


def test_머리글이_없고_본문이_꼴에_맞으면_본문을_쓰고_경고가_없다():
    # 머리글을 싣지 않는 옛 backend 와의 호환 — 지금의 동작
    assert resolve_trace_id(None, "req-1") == ("req-1", None)


@pytest.mark.parametrize("header_value", INVALID_VALUES)
def test_머리글이_꼴에_틀리고_본문이_꼴에_맞으면_본문을_쓰고_경고한다(header_value):
    assert resolve_trace_id(header_value, "req-1") == (
        "req-1", "request id mismatch: header=invalid body=req-1")


@pytest.mark.parametrize("body_value", INVALID_VALUES)
def test_머리글이_없고_본문이_꼴에_틀리면_새_ID_를_만들고_경고한다(body_value):
    trace_id, warning = resolve_trace_id(None, body_value)
    assert GENERATED_FORM.fullmatch(trace_id)
    assert warning == "request id mismatch: header=absent body=invalid"


def test_머리글과_본문이_모두_꼴에_틀리면_새_ID_를_만들고_경고한다():
    trace_id, warning = resolve_trace_id("a:b", "c d")
    assert GENERATED_FORM.fullmatch(trace_id)
    assert warning == "request id mismatch: header=invalid body=invalid"


def test_새로_만드는_ID_는_부를_때마다_다르다():
    first_trace_id, _ = resolve_trace_id(None, "a:b")
    second_trace_id, _ = resolve_trace_id(None, "a:b")
    assert first_trace_id != second_trace_id


def test_길이_경계_64자는_받고_65자는_받지_않는다():
    longest = "A" * 64
    assert resolve_trace_id(longest, longest) == (longest, None)
    assert resolve_trace_id(None, longest) == (longest, None)
    assert resolve_trace_id("A" * 65, "req-1") == ("req-1", "request id mismatch: header=invalid body=req-1")


def test_꼴의_모든_글자_종류를_받는다():
    every_kind = "azAZ09_-"
    assert resolve_trace_id(every_kind, every_kind) == (every_kind, None)
    assert resolve_trace_id(None, every_kind) == (every_kind, None)
