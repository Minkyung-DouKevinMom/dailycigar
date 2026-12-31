"""
노벤타 지출 / 영업이익 정본(whisky_db.insert_expense / get_expenses / summarize_operating*) 테스트.

기준: 지출은 whisky.db whisky_expense 에만 저장(데일리시가 expense_txn 과 분리), 금액은 실지급액,
영업이익 = 매출총이익 − 손실·서비스 원가 − 지출.
"""
from __future__ import annotations

import pytest

from modules.whisky import whisky_db as wdb


@pytest.fixture
def sample(tmp_path, monkeypatch):
    monkeypatch.setenv("WHISKY_DB_PATH", str(tmp_path / "whisky_expense.db"))
    a = wdb.insert_product("A 위스키", bottle_ml=700, glass_ml=30, glass_price=11000)
    wdb.insert_purchase("2026-11-01", a, bottle_qty=2, unit_cost=70000)          # ml당 100원
    wdb.insert_stock_out("2026-11-20", a, wdb.OUT_GLASS_SALE, qty=10, amount=110000)  # 원가 30,000
    wdb.insert_stock_out("2026-12-02", a, wdb.OUT_GLASS_SALE, qty=2, amount=22000)    # 원가 6,000
    wdb.insert_stock_out("2026-12-03", a, wdb.OUT_ETC, qty=1, notes="서비스")          # 손실 3,000
    wdb.insert_expense("2026-11-30", "임대료", 50000, "건물주")
    wdb.insert_expense("2026-12-05", "인건비", 20000)
    wdb.insert_expense("2026-12-20", "기타", 1000, notes="소모품")
    return a


def test_empty_db(tmp_path, monkeypatch):
    monkeypatch.setenv("WHISKY_DB_PATH", str(tmp_path / "empty.db"))
    exp = wdb.get_expenses()
    assert exp.empty and list(exp.columns) == wdb.EXPENSE_COLUMNS
    op = wdb.summarize_operating(wdb.load_sales(), exp)
    assert op["expense"] == 0 and op["operating_profit"] == 0 and op["operating_rate"] == 0
    assert wdb.summarize_operating_by_month(wdb.load_sales(), exp).empty


def test_expense_insert_filter_delete(sample):
    assert wdb.get_expenses()["amount"].sum() == pytest.approx(71000)
    dec = wdb.get_expenses("2026-12-01", "2026-12-31")
    assert dec["amount"].sum() == pytest.approx(21000)
    assert dec.iloc[0]["expense_date"] == "2026-12-20"  # 최근 날짜 순
    wdb.delete_expense(int(dec.iloc[0]["id"]))
    assert wdb.get_expenses("2026-12-01", "2026-12-31")["amount"].sum() == pytest.approx(20000)
    with pytest.raises(ValueError):
        wdb.insert_expense("2026-12-01", "임대료", 0)
    with pytest.raises(ValueError):
        wdb.insert_expense("2026-12-01", "", 1000)


def test_operating_profit_basis(sample):
    op = wdb.summarize_operating(wdb.load_sales(), wdb.get_expenses())
    assert op["sales"] == pytest.approx(132000)
    assert op["margin"] == pytest.approx(132000 - 36000)
    assert op["loss"] == pytest.approx(3000)
    assert op["expense"] == pytest.approx(71000)
    assert op["operating_profit"] == pytest.approx(96000 - 3000 - 71000)


def test_operating_by_month_matches_total(sample):
    sales, exp = wdb.load_sales(), wdb.get_expenses()
    m = wdb.summarize_operating_by_month(sales, exp).set_index("month")
    assert list(m.index) == ["2026-11", "2026-12"]
    assert m.loc["2026-11", "operating_profit"] == pytest.approx(80000 - 50000)
    assert m.loc["2026-12", "operating_profit"] == pytest.approx(16000 - 3000 - 21000)
    assert m["operating_profit"].sum() == pytest.approx(wdb.summarize_operating(sales, exp)["operating_profit"])


def test_expense_only_month_listed(sample):
    """매출이 없는 달의 지출도 월별 손익에 나온다."""
    wdb.insert_expense("2027-01-05", "임대료", 50000)
    m = wdb.summarize_operating_by_month(wdb.load_sales(), wdb.get_expenses()).set_index("month")
    assert m.loc["2027-01", "sales"] == 0 and m.loc["2027-01", "operating_profit"] == pytest.approx(-50000)


def test_existing_db_gets_expense_table(tmp_path, monkeypatch):
    """지출 테이블이 없던 예전 whisky.db 도 열 때 테이블이 생긴다."""
    import sqlite3
    path = tmp_path / "old.db"
    sqlite3.connect(path).close()
    monkeypatch.setenv("WHISKY_DB_PATH", str(path))
    wdb.insert_expense("2026-12-01", "관리비", 30000)
    assert wdb.get_expenses()["amount"].tolist() == [30000]
