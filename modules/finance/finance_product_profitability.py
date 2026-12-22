import pandas as pd
import streamlit as st
import plotly.express as px

from modules.common.dbutil import get_conn
from modules.common.fmt import fmt_krw, apply_currency_format as apply_currency
from modules.common.sales_query import load_retail_sales, load_wholesale_sales
from modules.common.store_scope import render_store_scope, render_scope_note, is_store_scoped

PROFIT_COLUMNS = ["product_code", "product_name", "qty", "net_sales_amount", "total_korea_cost_krw", "retail_gross_profit_krw"]


# =========================
# 데이터 로딩 (정본: modules.common.sales_query)
# =========================
def get_retail(conn, store_code: str | None = None) -> pd.DataFrame:
    """소매 (부가세 제외 매출, 시가 외 원가/이익 보정 완료). store_code=None 은 전체."""
    df = load_retail_sales(conn, store_code=store_code)
    if df.empty:
        return pd.DataFrame(columns=PROFIT_COLUMNS)
    return df[PROFIT_COLUMNS].copy()


def get_wholesale(conn, store_code: str | None = None) -> pd.DataFrame:
    """도매. 매장 구분이 없어 매장을 고르면 빈 데이터."""
    if is_store_scoped(store_code):
        return pd.DataFrame(columns=PROFIT_COLUMNS)
    df = load_wholesale_sales(conn)
    if df.empty:
        return pd.DataFrame(columns=PROFIT_COLUMNS)
    return df.rename(columns={"gross_profit_krw": "retail_gross_profit_krw"})[PROFIT_COLUMNS].copy()


# =========================
# 메인
# =========================
def render():
    st.markdown("## 제품별 수익성")

    conn = get_conn()

    try:
        store_code = render_store_scope(key="fin_product_store")
        render_scope_note(store_code)

        retail = get_retail(conn, store_code)
        wholesale = get_wholesale(conn, store_code)

        frames = []
        if not retail.empty:
            frames.append(retail)
        if not wholesale.empty:
            frames.append(wholesale)

        if not frames:
            st.warning("데이터가 없습니다.")
            return

        df = pd.concat(frames, ignore_index=True)

        # 숫자 처리
        for col in ["qty", "net_sales_amount", "total_korea_cost_krw", "retail_gross_profit_krw"]:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

        # 집계
        grouped = df.groupby(
            ["product_code", "product_name"],
            dropna=False
        ).agg(
            판매수량=("qty", "sum"),
            매출액=("net_sales_amount", "sum"),
            원가=("total_korea_cost_krw", "sum"),
            이익=("retail_gross_profit_krw", "sum")
        ).reset_index()

        grouped["마진율(%)"] = grouped.apply(
            lambda x: round((x["이익"] / x["매출액"] * 100), 1) if x["매출액"] else 0,
            axis=1
        )

        # KPI
        total_sales = grouped["매출액"].sum()
        total_profit = grouped["이익"].sum()
        total_qty = grouped["판매수량"].sum()
        total_products = len(grouped)

        c1, c2, c3, c4 = st.columns(4)
        c1.metric("총매출", fmt_krw(total_sales))
        c2.metric("총이익", fmt_krw(total_profit))
        c3.metric("총판매수량", f"{int(total_qty):,}")
        c4.metric("상품수", f"{total_products:,}")

        st.divider()

        # 검색
        keyword = st.text_input("상품 검색")

        if keyword:
            grouped = grouped[
                grouped["product_name"].str.contains(keyword, case=False, na=False)
            ]

        # 정렬
        grouped = grouped.sort_values("매출액", ascending=False)

        # 표
        show_df = grouped.rename(columns={
            "product_code": "상품코드",
            "product_name": "상품명"
        })

        show_df = apply_currency(show_df, ["매출액", "원가", "이익"])

        st.dataframe(show_df, use_container_width=True, height=500, hide_index=True)

        # ======================
        # TOP 차트
        # ======================
        st.markdown("### 상위 제품 분석")

        basis = st.radio(
            "기준 선택",
            ["매출 기준", "이익 기준"],
            horizontal=True
        )

        metric = "매출액" if basis == "매출 기준" else "이익"

        top_df = grouped.sort_values("마진율(%)", ascending=False).head(20)

        fig = px.bar(
            top_df,
            x="product_code",
            y=metric,
            text=top_df["마진율(%)"].apply(lambda v: f"{v}%"),
            labels={"product_code": "상품코드", metric: metric},
            color="마진율(%)",
            color_continuous_scale="RdYlGn",
        )
        fig.update_traces(textposition="outside")
        fig.update_layout(
            xaxis_title="상품코드",
            yaxis_title=metric,
            coloraxis_colorbar_title="마진율(%)",
        )

        st.plotly_chart(
            fig,
            use_container_width=True,
            config={
                "scrollZoom": False,
                "displayModeBar": False,
            },
        )

        # ======================
        # 다운로드
        # ======================
        excel = grouped.copy()
        excel_bytes = excel.to_csv(index=False).encode("utf-8-sig")

        st.download_button(
            "엑셀 다운로드",
            data=excel_bytes,
            file_name="product_profitability.csv",
            mime="text/csv"
        )

    finally:
        conn.close()


if __name__ == "__main__":
    render()