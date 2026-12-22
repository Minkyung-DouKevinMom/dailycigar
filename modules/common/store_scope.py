"""
매장 범위(전체 / 매장별) 선택 공통 헬퍼 (정본).

대시보드·홈·재무·분석 화면이 같은 규칙으로 매장 필터를 쓰도록 한 곳에 모았다.

규칙
- 선택값은 store_code(예: "망포", "영통") 또는 None(=전체).
- 매장을 고르면 **소매 매출만** 그 매장 것으로 집계한다
  (정본 load_retail_sales(store_code=...) 사용).
- 도매 매출·지출·월 목표는 매장 구분이 없는 회사 전체 값이라 매장 선택 시 제외한다.
  ('전체'를 고르면 지금까지와 똑같이 소매+도매+지출을 모두 보여준다.)
- 운영 매장이 1곳뿐이면 선택 박스를 보여주지 않고 None(전체)을 돌려준다.
"""
from __future__ import annotations

from typing import Optional

import pandas as pd
import streamlit as st

import db

ALL_LABEL = "전체"

SCOPE_NOTE = (
    "※ 매장을 고르면 그 매장의 **소매** 매출·이익만 보여줍니다. "
    "도매 매출과 지출·월 목표는 매장 구분이 없어 '전체'에서만 포함됩니다."
)


def get_store_options() -> pd.DataFrame:
    """필터에 쓸 매장 목록 (종료된 매장 포함, sort_order 순). store_code, store_name."""
    # 조회 화면이므로 DB 를 고치지 않는다 (store_mst 가 없으면 필터를 숨김)
    try:
        stores = db.get_all_stores()
    except Exception:
        return pd.DataFrame(columns=["store_code", "store_name"])
    if stores is None or stores.empty:
        return pd.DataFrame(columns=["store_code", "store_name"])
    return stores[["store_code", "store_name"]].reset_index(drop=True)


def render_store_scope(key: str, label: str = "매장", stores: Optional[pd.DataFrame] = None) -> Optional[str]:
    """매장 선택 박스. 매장이 2곳 이상일 때만 표시. 반환: store_code 또는 None(전체)."""
    stores = get_store_options() if stores is None else stores
    if len(stores) < 2:
        return None
    names = dict(zip(stores["store_code"], stores["store_name"]))
    options = [None] + stores["store_code"].tolist()
    return st.selectbox(
        label,
        options,
        index=0,
        format_func=lambda c: ALL_LABEL if c is None else names.get(c, c),
        key=key,
        help="매장을 고르면 그 매장의 소매 매출·이익만 집계합니다. 도매·지출은 '전체'에서만 포함됩니다.",
    )


def is_store_scoped(store_code: Optional[str]) -> bool:
    return store_code is not None and str(store_code).strip() != ""


def render_scope_note(store_code: Optional[str]) -> None:
    if is_store_scoped(store_code):
        st.caption(SCOPE_NOTE)
