"""
공통 UI 테마/사이드바 (정본).

모든 화면 파일에 복사되어 있던 사이드바 네비게이션 블록을 이 모듈 하나로 통일한다.
디자인은 Streamlit 기본 테마를 그대로 쓴다 (전역 CSS 없음). 화면 파일은 아래 두 함수만 호출한다.

    from modules.common.theme import inject_global_theme, render_sidebar
    st.set_page_config(page_title="...", layout="wide")
    inject_global_theme()
    render_sidebar(active="소매관리")
"""
from __future__ import annotations

import streamlit as st

# (사이드바 표시 라벨, 페이지 경로, 구분선 뒤에 올지 여부)
NAV_ITEMS = [
    ("HOME", "DAILY_CIGAR.py"),
    ("대시보드", "pages/1_대시보드.py"),
    ("기준정보", "pages/2_기준정보.py"),
    None,  # divider
    ("수입관리", "pages/3_수입관리.py"),
    ("소매관리", "pages/4_소매관리.py"),
    ("도매관리", "pages/4_도매관리.py"),
    ("재무관리", "pages/5_재무관리.py"),
    ("분석", "pages/6_분석.py"),
    None,
    ("문서출력", "pages/7_문서출력.py"),
    ("매장운영", "pages/8_매장운영.py"),
    ("재고관리", "pages/9_재고관리.py"),
]


# 노벤타(위스키, 개인사업자)는 데일리시가와 장부(DB)가 분리돼 있어 메뉴도 따로 둔다.
WHISKY_PAGE = "pages/10_위스키.py"
WHISKY_NAV_ITEMS = [
    ("HOME", WHISKY_PAGE),
    ("대시보드", "pages/11_위스키_대시보드.py"),
    ("기준정보", "pages/12_위스키_기준정보.py"),
    None,  # divider
    ("매입관리", "pages/13_위스키_매입관리.py"),
    ("판매관리", "pages/14_위스키_판매관리.py"),
    ("재고관리", "pages/15_위스키_재고관리.py"),
    ("지출관리", "pages/16_위스키_지출관리.py"),
]


def render_sidebar(active: str | None = None, business: str = "cigar") -> None:
    """공통 사이드바 네비게이션. 현재 페이지 강조는 st.page_link 기본 동작에 맡긴다 (active 는 호환용).

    business="whisky" 이면 노벤타(위스키, 개인사업자) 메뉴를, 그 외에는 데일리시가 메뉴를 보여준다.
    """
    with st.sidebar:
        if business == "whisky":
            st.markdown("**NOVENTA**")
            for item in WHISKY_NAV_ITEMS:
                if item is None:
                    st.divider()
                    continue
                label, path = item
                st.page_link(path, label=label)
            st.divider()
            st.page_link("DAILY_CIGAR.py", label="데일리시가로 이동")
            return

        st.markdown("**DAILY CIGAR**")
        for item in NAV_ITEMS:
            if item is None:
                st.divider()
                continue
            label, path = item
            st.page_link(path, label=label)
        st.divider()
        st.page_link(WHISKY_PAGE, label="노벤타로 이동")


def inject_global_theme() -> None:
    """예전에는 전역 CSS(그라데이션·카드 그림자·어두운 사이드바 등)를 넣었으나,
    화면을 단순하고 가볍게 유지하기 위해 Streamlit 기본 디자인을 그대로 쓴다.
    (화면 파일들이 호출하므로 함수는 남겨 둔다.)"""
    return None
