"""
위스키 매출/이익 정본(load_sales / summarize_*) 테스트.

기준(간이과세자): 매출 = 판매금액(결제금액) 그대로, 원가 = 차감 ml × ml당 평균 매입가, 마진 = 매출 − 원가.
기타 출고·실사 조정은 매출·마진에 넣지 않고 손실 원가로 따로 집계.
HOME·대시보드가 쓰는 요약(전체/상품별/월별)은 같은 정본에서 나오므로 합계가 서로 같아야 한다.
"""
from __future__ import annotations

import pandas as pd
import pytest

from modules.whisky import whisky_db as wdb


@pytest.fixture
def sample(tmp_path, monkeypatch):
    monkeypatch.setenv("WHISKY_DB_PATH", str(tmp_path / "whisky_sales.db"))
    a = wdb.insert_product("A 위스키", bottle_ml=700, glass_ml=30, bottle_price=154000, glass_price=11000)
    b = wdb.insert_product("B 위스키", bottle_ml=700, glass_ml=30, bottle_price=220000, glass_price=16500)
    wdb.insert_purchase("2026-11-01", a, bottle_qty=4, unit_cost=70000)   # ml당 100원
    wdb.insert_purchase("2026-11-01", b, bottle_qty=2, unit_cost=140000)  # ml당 200원
    wdb.insert_stock_out("2026-11-20", a, wdb.OUT_GLASS_SALE, qty=10, amount=110000)
    wdb.insert_stock_out("2026-12-02", a, wdb.OUT_BOTTLE_SALE, qty=1, amount=154000)
    wdb.insert_stock_out("2026-12-03", b, wdb.OUT_GLASS_SALE, qty=2, amount=33000)
    wdb.insert_stock_out("2026-12-03", b, wdb.OUT_ETC, qty=1, notes="서비스")  # 30ml 손실
    wdb.apply_stocktake("2026-12-05", a, full_bottles=2, open_ml=350)           # 시스템 1800 → 1750, 50ml 손실
    return a, b


def test_empty_db_returns_empty_frames(tmp_path, monkeypatch):
    monkeypatch.setenv("WHISKY_DB_PATH", str(tmp_path / "empty.db"))
    df = wdb.load_sales()
    assert df.empty and list(df.columns) == wdb.SALES_COLUMNS
    s = wdb.summarize_sales(df)
    assert s["sales"] == 0 and s["margin"] == 0 and s["margin_rate"] == 0 and s["sale_count"] == 0
    assert wdb.summarize_by_product(df).empty and wdb.summarize_by_month(df).empty
    assert wdb.get_stock_outlook("2026-12-10").empty


def test_sales_cost_margin_basis(sample):
    df = wdb.load_sales()
    row = df[(df["product_name"] == "A 위스키") & (df["sales_type"] == "잔 판매")].iloc[0]
    assert wdb.SALES_VAT_RATE == 0  # 간이과세자: 부가세를 따로 빼지 않는다
    assert row["sales_amount"] == pytest.approx(110000)      # 결제금액 그대로
    assert row["cost_amount"] == pytest.approx(300 * 100)    # 300ml × 100원
    assert row["margin_amount"] == pytest.approx(80000)

    s = wdb.summarize_sales(df)
    assert s["sales"] == pytest.approx(110000 + 154000 + 33000)
    assert s["cost"] == pytest.approx(30000 + 70000 + 60 * 200)
    assert s["margin"] == pytest.approx(s["sales"] - s["cost"])
    assert s["margin_rate"] == pytest.approx(s["margin"] / s["sales"] * 100)
    assert (s["glass_qty"], s["bottle_qty"], s["sale_count"]) == (12, 1, 3)
    assert s["glass_sales"] + s["bottle_sales"] == pytest.approx(s["sales"])
    assert s["glass_margin"] + s["bottle_margin"] == pytest.approx(s["margin"])
    # 손실: B 서비스 30ml × 200 + A 실사 50ml × 100 — 매출·마진에는 들어가지 않는다
    assert s["loss"] == pytest.approx(30 * 200 + 50 * 100)


def test_date_filter(sample):
    nov = wdb.summarize_sales(wdb.load_sales("2026-11-01", "2026-11-30"))
    dec = wdb.summarize_sales(wdb.load_sales("2026-12-01", "2026-12-31"))
    total = wdb.summarize_sales(wdb.load_sales())
    assert nov["sales"] == pytest.approx(110000)
    for key in ("sales", "cost", "margin", "loss"):
        assert nov[key] + dec[key] == pytest.approx(total[key])


def test_product_and_month_summaries_match_total(sample):
    """HOME(전체 요약)과 대시보드(상품별·월별)가 같은 숫자를 보여야 한다."""
    df = wdb.load_sales()
    total = wdb.summarize_sales(df)
    by_product = wdb.summarize_by_product(df)
    by_month = wdb.summarize_by_month(df)
    for key in ("sales", "cost", "margin", "loss"):
        assert by_product[key].sum() == pytest.approx(total[key])
        assert by_month[key].sum() == pytest.approx(total[key])
    assert by_month["month"].tolist() == ["2026-11", "2026-12"]
    assert by_product["product_name"].tolist() == ["A 위스키", "B 위스키"]  # 매출 큰 순
    assert by_product["glass_qty"].sum() == total["glass_qty"]
    assert (by_month["glass_sales"] + by_month["bottle_sales"]).sum() == pytest.approx(total["sales"])


def test_cost_matches_stock_average(sample):
    """판매 원가의 ml당 단가는 재고 화면의 평균 병 매입가와 같은 기준이어야 한다."""
    stock = wdb.get_stock().set_index("product_id")
    for pid, per_ml in wdb.get_cost_per_ml().items():
        assert per_ml * stock.loc[pid, "bottle_ml"] == pytest.approx(stock.loc[pid, "avg_bottle_cost"])


def test_stock_outlook(sample):
    a, b = sample
    out = wdb.get_stock_outlook("2026-12-10", lookback_days=30).set_index("product_name")
    # A: 최근 30일(11/11~12/10) 판매 300ml + 700ml = 1000ml, 재고 1750ml
    assert out.loc["A 위스키", "sold_ml"] == 1000
    assert out.loc["A 위스키", "days_left"] == pytest.approx(1750 / (1000 / 30))
    assert out.loc["A 위스키", "days_since_sale"] == 8
    assert out.loc["A 위스키", "last_sale_date"] == pd.Timestamp("2026-12-02")

    # 판매 이력이 없는 상품은 소진 예상·경과일수가 비어 있다
    c = wdb.insert_product("C 위스키")
    wdb.insert_purchase("2026-12-01", c, bottle_qty=1, unit_cost=50000)
    out = wdb.get_stock_outlook("2026-12-10").set_index("product_name")
    assert pd.isna(out.loc["C 위스키", "days_left"]) and pd.isna(out.loc["C 위스키", "days_since_sale"])


def test_products_missing_cost(sample):
    """매입이 없는 상품을 팔면 원가 0 상품으로 표시되고, 매입 등록 후에는 빠진다."""
    a, _ = sample
    c = wdb.insert_product("C 위스키", bottle_ml=700, glass_ml=30, glass_price=20000)
    wdb.insert_stock_out("2026-12-10", c, wdb.OUT_GLASS_SALE, qty=1, amount=20000)
    df = wdb.load_sales()
    assert wdb.products_missing_cost(df) == ["C 위스키"]
    assert df.loc[df["product_id"] == c, "cost_amount"].sum() == 0
    wdb.insert_purchase("2026-12-11", c, bottle_qty=1, unit_cost=210000)  # ml당 300원
    df = wdb.load_sales()
    assert wdb.products_missing_cost(df) == []
    assert df.loc[df["product_id"] == c, "cost_amount"].sum() == pytest.approx(9000)


def test_guest_item_zero_margin_no_stock(sample):
    """게스트 상품(게스트 바텐더 칵테일): 매출은 잡히고 원가 = 매출(마진 0), 재고 차감·재고 목록·원가 경고 없음."""
    a, _ = sample
    before = wdb.summarize_sales(wdb.load_sales())
    g = wdb.insert_product("게스트 칵테일", category="게스트 칵테일", glass_price=14000, guest_item=1)
    wdb.insert_stock_out("2026-12-24", g, wdb.OUT_GLASS_SALE, qty=3, amount=42000)
    df = wdb.load_sales()
    after = wdb.summarize_sales(df)
    assert after["sales"] - before["sales"] == pytest.approx(42000)
    assert after["cost"] - before["cost"] == pytest.approx(42000)
    assert after["margin"] == pytest.approx(before["margin"])
    assert wdb.products_missing_cost(df) == []
    assert g not in set(wdb.get_stock()["product_id"])
    assert wdb.get_stock_outs().iloc[0]["total_ml"] == 0
    # 수정할 때 guest_item 을 생략하면 그대로 유지
    p = wdb.get_product(g)
    wdb.update_product(g, p["product_name"], "", p["category"], 700, 30, 0, 15000, 1, "")
    assert int(wdb.get_product(g)["guest_item"]) == 1


def test_guest_item_column_added_to_old_db(tmp_path, monkeypatch):
    """guest_item 컬럼이 없던 예전 whisky.db 도 열 때 컬럼이 추가되고 기존 상품은 0."""
    import sqlite3
    path = tmp_path / "old.db"
    conn = sqlite3.connect(path)
    conn.execute("""CREATE TABLE whisky_product (id INTEGER PRIMARY KEY AUTOINCREMENT, product_name TEXT NOT NULL UNIQUE,
        brand_name TEXT, category TEXT, bottle_ml REAL NOT NULL DEFAULT 700, glass_ml REAL NOT NULL DEFAULT 30,
        bottle_price REAL NOT NULL DEFAULT 0, glass_price REAL NOT NULL DEFAULT 0, is_active INTEGER NOT NULL DEFAULT 1,
        notes TEXT, created_at TEXT, updated_at TEXT)""")
    conn.execute("INSERT INTO whisky_product (product_name) VALUES ('옛 위스키')")
    conn.commit(); conn.close()
    monkeypatch.setenv("WHISKY_DB_PATH", str(path))
    assert wdb.get_products()["guest_item"].tolist() == [0]
    assert wdb.get_products()["menu_cost"].tolist() == [0]


def test_menu_cost_fixed_cost_no_stock(sample):
    """고정 원가 메뉴(핑거푸드): 원가 = 수량 × 1개당 원가, 재고 차감·재고 목록·원가 경고 없음, 서비스는 손실 원가."""
    before = wdb.summarize_sales(wdb.load_sales())
    f = wdb.insert_product("갈릭포테이토", category="핑거푸드", glass_price=11000, menu_cost=5500)
    wdb.insert_stock_out("2026-12-27", f, wdb.OUT_GLASS_SALE, qty=2, amount=22000)
    wdb.insert_stock_out("2026-12-27", f, wdb.OUT_ETC, qty=1, notes="서비스")
    df = wdb.load_sales()
    after = wdb.summarize_sales(df)
    assert after["sales"] - before["sales"] == pytest.approx(22000)
    assert after["cost"] - before["cost"] == pytest.approx(11000)
    assert after["margin"] - before["margin"] == pytest.approx(11000)
    assert after["loss"] - before["loss"] == pytest.approx(5500)
    assert wdb.products_missing_cost(df) == []
    assert f not in set(wdb.get_stock()["product_id"])
    assert (wdb.get_stock_outs().query("product_name == '갈릭포테이토'")["total_ml"] == 0).all()
    # 수정할 때 menu_cost 를 생략하면 그대로 유지, 값을 주면 바뀐 원가로 다시 계산
    p = wdb.get_product(f)
    wdb.update_product(f, p["product_name"], "", p["category"], 700, 30, 0, 11000, 1, "")
    assert float(wdb.get_product(f)["menu_cost"]) == 5500
    wdb.update_product(f, p["product_name"], "", p["category"], 700, 30, 0, 11000, 1, "", menu_cost=6000)
    row = wdb.summarize_by_product(wdb.load_sales()).set_index("product_name").loc["갈릭포테이토"]
    assert row["cost"] == pytest.approx(12000) and row["loss"] == pytest.approx(6000)
    with pytest.raises(ValueError):
        wdb.insert_product("마이너스", menu_cost=-1)


def test_products_missing_cost_only_non_stock_sales(sample):
    """조회 기간에 게스트 상품·고정 원가 메뉴만 팔렸어도 원가 미등록 확인이 오류 없이 빈 목록."""
    g = wdb.insert_product("게스트 칵테일", glass_price=14000, guest_item=1)
    f = wdb.insert_product("솔티포테이토", glass_price=10000, menu_cost=5000)
    wdb.insert_stock_out("2026-12-27", g, wdb.OUT_GLASS_SALE, qty=1, amount=14000)
    wdb.insert_stock_out("2026-12-27", f, wdb.OUT_GLASS_SALE, qty=1, amount=10000)
    assert wdb.products_missing_cost(wdb.load_sales("2026-12-27", "2026-12-27")) == []
