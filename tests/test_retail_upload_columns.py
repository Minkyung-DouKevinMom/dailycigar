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
