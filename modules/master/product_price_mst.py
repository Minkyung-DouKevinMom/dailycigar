from io import BytesIO

import streamlit as st
import pandas as pd
import plotly.graph_objects as go
from db import (
    get_all_product_price_mst,
    update_product_price_mst,
    delete_product_price_mst,
)


from modules.common.fmt import fmt_krw as _fmt  # 공통 포맷 함수 사용

COLUMN_LABELS = {
    "id": "ID",
    "product_name": "상품명",
    "size_name": "사이즈",
    "product_code": "상품코드",
    "supply_price_krw": "공급가",
    "retail_price_krw": "소비자가",
    "store_retail_price_krw": "매장운영가",
    "proposal_retail_price_krw": "소비자제안가",
    "takeout_price_krw": "포장가",
    "korea_cost_krw": "한국원가",
    "is_active": "활성",
    "ref_batch_id": "기준배치",
    "notes": "비고",
    "updated_at": "최종수정",
}
PRICE_LABELS = ["공급가", "소비자가", "매장운영가", "소비자제안가", "포장가", "한국원가"]
LIST_COLUMNS = ["ID", "상품코드", "상품명", "사이즈", *PRICE_LABELS, "활성", "기준배치", "최종수정"]


def build_price_excel(df: pd.DataFrame) -> bytes:
    """가격 마스터(필터 적용된 df)를 숫자 그대로 엑셀로 변환. 활성은 Y/N, 비고 포함."""
    out = df.rename(columns=COLUMN_LABELS)
    out["활성"] = out["활성"].apply(lambda x: "Y" if x == 1 else "N")
    cols = [c for c in LIST_COLUMNS[:-1] + ["비고", "최종수정"] if c in out.columns]
    buf = BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as writer:
        out[cols].to_excel(writer, index=False, sheet_name="가격마스터")
    return buf.getvalue()


def _render_margin_chart(
    df: pd.DataFrame,
    price_col: str,
    price_label: str,
    chart_key: str,
    top_n: int = 20,
):
    """활성 품목(is_active=1)의 한국원가 + 마진 누적 막대그래프 렌더링."""
    chart_df = df[df["is_active"] == 1][
        ["product_name", "size_name", price_col, "korea_cost_krw"]
    ].copy()
    chart_df = chart_df.dropna(subset=[price_col, "korea_cost_krw"])
    chart_df = chart_df[chart_df[price_col] > 0]

    chart_df["마진"] = chart_df[price_col] - chart_df["korea_cost_krw"]
    chart_df = chart_df[chart_df["마진"] > 0]  # 마진 양수인 항목만
    chart_df = chart_df.sort_values("마진", ascending=False).head(top_n)

    if chart_df.empty:
        st.info(f"{price_label} 기준 마진 데이터가 없습니다.")
        return

    chart_df["라벨"] = chart_df["product_name"] + "\n" + chart_df["size_name"].fillna("")

    n = len(chart_df)
    # x축을 숫자 인덱스로 사용 → 막대가 절대 겹치지 않음
    x_idx = list(range(n))
    chart_height = max(560, 380 + n * 14)
    tick_font   = max(8, min(11, 150 // n))
    inner_font  = max(7, min(10, 130 // n))

    hover_labels = chart_df["라벨"].tolist()

    fig = go.Figure()

    fig.add_trace(go.Bar(
        name="한국원가",
        x=x_idx,
        y=chart_df["korea_cost_krw"].tolist(),
        marker_color="#4C78A8",
        text=chart_df["korea_cost_krw"].apply(lambda v: f"₩{v:,.0f}").tolist(),
        textposition="inside",
        insidetextanchor="middle",
        textfont=dict(size=inner_font, color="white"),
        customdata=hover_labels,
        hovertemplate="<b>%{customdata}</b><br>한국원가: ₩%{y:,.0f}<extra></extra>",
    ))

    fig.add_trace(go.Bar(
        name="마진",
        x=x_idx,
        y=chart_df["마진"].tolist(),
        marker_color="#F58518",
        text=chart_df["마진"].apply(lambda v: f"₩{v:,.0f}").tolist(),
        textposition="inside",
        insidetextanchor="middle",
        textfont=dict(size=inner_font, color="white"),
        customdata=hover_labels,
        hovertemplate="<b>%{customdata}</b><br>마진: ₩%{y:,.0f}<extra></extra>",
    ))

    fig.update_layout(
        barmode="stack",
        bargap=0.25,           # 막대 사이 간격 (0~1) — 값 낮출수록 막대 굵어짐
        bargroupgap=0.05,
        title=dict(
            text=f"📊 {price_label} 기준 마진 상위 {n}개 품목 (활성 품목)",
            font=dict(size=15),
        ),
        xaxis=dict(
            title="상품명 / 사이즈",
            tickmode="array",
            tickvals=x_idx,
            ticktext=chart_df["라벨"].tolist(),
            tickangle=-45,
            tickfont=dict(size=tick_font),
        ),
        yaxis=dict(
            title="금액 (₩)",
            tickformat=",",
        ),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        height=chart_height,
        margin=dict(b=160),
        hovermode="x unified",
    )

    st.plotly_chart(fig, use_container_width=True, key=chart_key)


def render():
    st.subheader("💰 가격 마스터")
    st.caption("수입제품 저장 시 자동 갱신됩니다. 직접 수정도 가능합니다.")

    df = get_all_product_price_mst()

    # ── 검색 필터 ──────────────────────────────────
    col_s1, col_s2, col_s3 = st.columns([2, 2, 1])
    with col_s1:
        kw = st.text_input("검색 (상품명 / 사이즈 / 코드)", key="ppm_search")
    with col_s2:
        active_filter = st.selectbox("활성 여부", ["전체", "활성만", "비활성만"], key="ppm_active")
    with col_s3:
        st.write("")
        st.write("")
        st.button("🔄 새로고침", use_container_width=True, key="ppm_refresh")

    if not df.empty:
        if kw.strip():
            mask = (
                df["product_name"].str.contains(kw.strip(), case=False, na=False)
                | df["size_name"].str.contains(kw.strip(), case=False, na=False)
                | df["product_code"].fillna("").str.contains(kw.strip(), case=False, na=False)
            )
            df = df[mask]
        if active_filter == "활성만":
            df = df[df["is_active"] == 1]
        elif active_filter == "비활성만":
            df = df[df["is_active"] == 0]

    # ── 요약 카드 ──────────────────────────────────
    if not df.empty:
        total = len(df)
        active_cnt = int((df["is_active"] == 1).sum())

        m1, m2 = st.columns(2)
        m3, m4, m5 = st.columns(3)
        m1.metric("전체 품목", f"{total:,}개")
        m2.metric("활성", f"{active_cnt:,}개")
        m3.metric("평균 공급가", _fmt(df["supply_price_krw"].mean()))
        m4.metric("평균 소비자가", _fmt(df["retail_price_krw"].mean()))
        m5.metric("평균 매장운영가", _fmt(df["store_retail_price_krw"].mean()))

    st.divider()

    # ── 목록 테이블 ────────────────────────────────
    if df.empty:
        st.info("등록된 가격 마스터가 없습니다. 수입관리에서 제품을 저장하면 자동으로 등록됩니다.")
        return

    show_df = df.rename(columns=COLUMN_LABELS).copy()

    for col in PRICE_LABELS:
        if col in show_df.columns:
            show_df[col] = show_df[col].apply(
                lambda x: f"₩{x:,.0f}" if pd.notna(x) else ""
            )
    show_df["활성"] = show_df["활성"].apply(lambda x: "✅" if x == 1 else "❌")

    show_df = show_df[[c for c in LIST_COLUMNS if c in show_df.columns]]

    st.dataframe(show_df, use_container_width=True, hide_index=True, height=340)
    cap_col, dl_col = st.columns([3, 1])
    cap_col.caption(f"{len(show_df):,}건 조회")
    dl_col.download_button(
        "📥 엑셀 다운로드",
        data=build_price_excel(df),
        file_name=f"가격마스터_{pd.Timestamp.today():%Y%m%d}.xlsx",
        mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        use_container_width=True,
        key="ppm_download",
    )

    st.divider()

    # ── 마진 분석 그래프 ───────────────────────────
    st.markdown("### 📈 마진 분석")

    top_n = st.slider("상위 품목 수", min_value=5, max_value=50, value=20, step=5, key="ppm_topn")

    tab1, tab2 = st.tabs(["소비자제안가 기준 마진", "매장운영가 기준 마진"])

    with tab1:
        _render_margin_chart(
            df=df,
            price_col="proposal_retail_price_krw",
            price_label="소비자제안가",
            chart_key="chart_proposal",
            top_n=top_n,
        )

    with tab2:
        _render_margin_chart(
            df=df,
            price_col="store_retail_price_krw",
            price_label="매장운영가",
            chart_key="chart_store",
            top_n=top_n,
        )

    st.divider()

    # ── 수정 / 삭제 ────────────────────────────────
    st.markdown("### ✏️ 수정 / 삭제")

    item_options = {
        f'{int(row["ID"])} | {row["상품명"]} | {row["사이즈"]}': int(row["ID"])
        for _, row in show_df.iterrows()
    }
    selected_label = st.selectbox("수정할 항목 선택", list(item_options.keys()), key="ppm_select")
    selected_id = item_options[selected_label]

    raw_row = df[df["id"] == selected_id].iloc[0].to_dict()

    with st.form("ppm_edit_form"):
        e1, e2, e3, e4 = st.columns(4)
        new_supply = e1.number_input(
            "공급가", min_value=0,
            value=int(round(float(raw_row.get("supply_price_krw") or 0))),
            step=100, format="%d"
        )
        new_retail = e2.number_input(
            "소비자가", min_value=0,
            value=int(round(float(raw_row.get("retail_price_krw") or 0))),
            step=100, format="%d"
        )
        new_store = e3.number_input(
            "매장운영가", min_value=0,
            value=int(round(float(raw_row.get("store_retail_price_krw") or 0))),
            step=100, format="%d"
        )
        new_proposal = e4.number_input(
            "소비자제안가", min_value=0,
            value=int(round(float(raw_row.get("proposal_retail_price_krw") or 0))),
            step=100, format="%d"
        )

        takeout_raw = raw_row.get("takeout_price_krw")
        new_takeout = st.number_input(
            "포장가 (0 = 미설정)", min_value=0,
            value=0 if pd.isna(takeout_raw) else int(round(float(takeout_raw))),
            step=100, format="%d",
            help="포장 손님용 가격 (시가 전용). 0 으로 두면 미설정으로 저장됩니다.",
        )

        e5, e6 = st.columns([1, 3])
        new_active = e5.selectbox(
            "활성 여부", ["활성", "비활성"],
            index=0 if (raw_row.get("is_active") or 1) == 1 else 1,
            key=f"ppm_active_sel_{selected_id}"
        )
        new_notes = e6.text_input(
            "비고", value="" if pd.isna(raw_row.get("notes")) else str(raw_row.get("notes") or ""),
            key=f"ppm_notes_{selected_id}"
        )

        st.caption(
            f"상품명: **{raw_row['product_name']}** | 사이즈: **{raw_row['size_name']}** "
            f"| 한국원가(참고): {_fmt(raw_row.get('korea_cost_krw'))} "
            f"| 기준배치 ID: {raw_row.get('ref_batch_id', '-')}"
        )

        btn_save, btn_del, _ = st.columns([1, 1, 5])
        save_btn = btn_save.form_submit_button("💾 저장", use_container_width=True, type="primary")
        del_btn  = btn_del.form_submit_button("🗑️ 삭제", use_container_width=True)

        if save_btn:
            update_product_price_mst(
                price_id=selected_id,
                supply_price_krw=float(new_supply),
                retail_price_krw=float(new_retail),
                store_retail_price_krw=float(new_store),
                proposal_retail_price_krw=float(new_proposal),
                is_active=1 if new_active == "활성" else 0,
                notes=new_notes.strip() or None,
                takeout_price_krw=float(new_takeout) if new_takeout > 0 else None,
            )
            st.success("저장되었습니다.")
            st.rerun()

        if del_btn:
            delete_product_price_mst(selected_id)
            st.success("삭제되었습니다.")
            st.rerun()