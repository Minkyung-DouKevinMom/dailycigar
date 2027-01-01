"""
매장 메뉴판 가격은 가격 마스터(product_price_mst, 판매 중 행)의 현재 가격을 읽는다.
수입 기록(import_item)의 가격은 그대로 두고, 가격 화면에서만 고치면 메뉴판도 바뀌어야 한다.
"""
from __future__ import annotations

import sqlite3

import db


def test_menu_board_reads_price_master(db_path):
    menu = db.get_store_menu_view()
    prices = db.get_all_product_price_mst()
    active = prices[prices["is_active"] == 1].set_index("product_code")
    on_master = menu[menu["product_code"].isin(active.index)]
    assert not on_master.empty
    # 메뉴판 가격 = 가격 마스터 매장운영가 / 소비자제안가
    assert (on_master["store_retail_price_krw"].values
            == on_master["product_code"].map(active["store_retail_price_krw"]).values).all()
    assert (on_master["proposal_retail_price_krw"].values
            == on_master["product_code"].map(active["proposal_retail_price_krw"]).values).all()

    # 가격 마스터만 고치면 메뉴판이 따라 바뀌고, 수입 기록 가격은 그대로
    code = on_master.iloc[0]["product_code"]
    row = active.loc[code]
    c = sqlite3.connect(str(db_path))
    before_import = c.execute("SELECT SUM(COALESCE(store_retail_price_krw,0)) FROM import_item").fetchone()[0]
    c.close()
    try:
        db.update_product_price_mst(
            price_id=int(row["id"]), supply_price_krw=row["supply_price_krw"], retail_price_krw=row["retail_price_krw"],
            store_retail_price_krw=row["store_retail_price_krw"] + 1000,
            proposal_retail_price_krw=row["proposal_retail_price_krw"], is_active=1, notes=row["notes"],
        )
        changed = db.get_store_menu_view().set_index("product_code").loc[code]
        assert float(changed["store_retail_price_krw"]) == float(row["store_retail_price_krw"]) + 1000
        c = sqlite3.connect(str(db_path))
        assert c.execute("SELECT SUM(COALESCE(store_retail_price_krw,0)) FROM import_item").fetchone()[0] == before_import
        c.close()
    finally:
        db.update_product_price_mst(
            price_id=int(row["id"]), supply_price_krw=row["supply_price_krw"], retail_price_krw=row["retail_price_krw"],
            store_retail_price_krw=row["store_retail_price_krw"],
            proposal_retail_price_krw=row["proposal_retail_price_krw"], is_active=1, notes=row["notes"],
        )
