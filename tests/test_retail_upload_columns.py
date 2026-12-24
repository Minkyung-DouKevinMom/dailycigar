"""
POS 엑셀 컬럼명 변경 회귀 테스트.

2026-12 POS 엑셀에서 "실판매금액 (할인, 옵션 포함)" 이 "실판매금액 (할인, 옵션 반영)" 으로 바뀌어
업로드가 '필수 컬럼 없음' 으로 막혔다. 두 이름 모두 표준 컬럼으로 읽혀야 한다.
"""
from __future__ import annotations

import pandas as pd
import pytest

from modules.management import retail_upload as ru


@pytest.mark.parametrize("col", [
    "실판매금액 \n (할인, 옵션 포함)",
    "실판매금액 \n (할인, 옵션 반영)",
    "실판매금액 (할인, 옵션 반영)",
])
def test_net_sales_column_alias(col):
    df = pd.DataFrame({col: [1000], "상품명": ["TAB(R)"]})
    out = ru.normalize_item_columns(df)
    assert ru.NET_SALES_COLUMN in out.columns
    assert ru.NET_SALES_COLUMN in ru.REQUIRED_COLUMNS
    assert out[ru.NET_SALES_COLUMN].tolist() == [1000]
    assert "상품명" in out.columns


@pytest.mark.parametrize(
    "pos_code, pos_name, expected",
    [
        (float("nan"), "TAB(C)", "TAB(C)"),          # 망포점: 상품코드 비어 있음 → 상품명이 코드
        (None, "@사용료", "사용료"),                   # 망포점: 상품명 별칭 적용
        ("", "DJU 빈티지 하프코로나", "DJU(HC)"),
        ("라운지입장료", "라운지 입장료", "라운지입장료"),  # 영통점: 상품코드 칸 사용
        ("시가차지", "외부 시가 반입료", "시가차지"),
        (" TAB(R) ", "TAB(R)", "TAB(R)"),
    ],
)
def test_pos_item_code_prefers_code_column(pos_code, pos_name, expected):
    assert ru.pos_item_code(pos_code, pos_name) == expected


@pytest.mark.parametrize("pos_category, expected", [
    ("시가", "CIGAR"),      # 영통점 POS
    ("CIGAR", "CIGAR"),     # 망포점 POS
    ("사이드", "SIDE"),
    ("SIDE", "SIDE"),
    ("음료", "음료"),
    ("핑거푸드", "핑거푸드"),
])
def test_category_normalized_for_stock(pos_category, expected):
    """재고 차감은 category = 'CIGAR' 만 세므로 매장별 POS 카테고리명을 통일한다."""
    assert ru.normalize_category(pos_category) == expected
