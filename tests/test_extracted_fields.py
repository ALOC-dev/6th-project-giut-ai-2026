"""ExtractedFields 평가용 비교 로직 (상금 정규화)"""

from dataclasses import fields

import pytest

from llm.schema import ExtractedFields


def _empty(**values) -> ExtractedFields:
    data = {field.name: None for field in fields(ExtractedFields)}
    data.update(values)
    return ExtractedFields(**data)


@pytest.mark.parametrize(
    "value, expected",
    [
        ("1,000만원", "10000000원"),
        ("1,500,000원", "1500000원"),
        ("1,2,3", "123"),
        # 앞뒤가 모두 숫자가 아닌 콤마는 유지
        ("대상 1,000원, 우수상", "대상 1000원, 우수상"),
        ("1,,2", "1,,2"),
        (",1", ",1"),
        ("", ""),
    ],
)
def test_normalize_prize_removes_only_commas_between_digits(value, expected):
    assert _empty()._normalize_prize(value) == expected


@pytest.mark.parametrize("value", ["100,", "1등 100만원,", "1,"])
def test_normalize_prize_trailing_comma_does_not_raise(value):
    # 회귀: 숫자 뒤 콤마로 끝나면 i + 1 인덱스 접근으로 IndexError가 나던 문제
    assert _empty()._normalize_prize(value).endswith(",")


def test_compare_normalizes_prize_info():
    # 회귀: field.name == "prize"로 비교해 prize_info에 상금 정규화가 적용되지 않던 문제
    result = _empty(prize_info="1등 1,000만원").compare(
        _empty(prize_info="1등 10000000원")
    )
    assert result["prize_info"] == "PRIZE_NORMALIZED"
