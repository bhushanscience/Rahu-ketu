"""Regression checks for the root ZoNer Shop workflows.

These tests intentionally inspect the source without connecting to Telegram or a
production database. Integration tests require disposable credentials and DB.
"""
import ast
from pathlib import Path

SOURCE = Path(__file__).resolve().parents[1] / "bot.py"
TEXT = SOURCE.read_text(encoding="utf-8")
TREE = ast.parse(TEXT)


def function_source(name: str) -> str:
    for node in TREE.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name:
            return ast.get_source_segment(TEXT, node) or ""
    raise AssertionError(f"Missing function: {name}")


def test_shop_admin_and_stock_handlers_are_registered():
    for name in (
        "a_stockmgr", "a_stocklist", "a_stockdel", "a_pedit", "a_pdelete",
        "a_order", "done", "w_pedit", "w_stock",
    ):
        function_source(name)
    assert '"pedit": w_pedit' in TEXT
    assert 'CommandHandler("done", done)' in TEXT


def test_stock_upload_supports_multiple_messages_and_explicit_finish():
    source = function_source("w_stock")
    assert 'context.user_data["await"] = ("stock", pid)' in source
    assert 'context.user_data["stock_upload_count"]' in source
    assert "dict.fromkeys(items)" in source
    assert "existing_content" in source
    assert "blank-line-separated" in function_source("a_us") or "Send stock as blank-line-separated" in TEXT
    assert "CommandHandler(\"done\", done)" in TEXT


def test_wallet_and_payment_mutations_are_transactional():
    for name in ("a_pay", "w_editwallet", "w_bulk"):
        assert "async with c.transaction()" in function_source(name)
    assert "shop_wallet_transactions" in function_source("a_pay")
    assert "shop_wallet_transactions" in function_source("w_editwallet")
    assert "shop_wallet_transactions" in function_source("w_bulk")


def test_product_archive_and_stock_delete_preserve_history():
    archive = function_source("a_pdelete")
    stock_delete = function_source("a_stockdel")
    assert "active=FALSE" in archive
    assert "DELETE FROM stock" in stock_delete
    assert "AND NOT sold" in stock_delete
    assert "order_id" not in stock_delete or "sold" in stock_delete


def test_admin_order_detail_is_read_only_and_exposes_status():
    detail = function_source("a_order")
    assert "SELECT o.*" in detail
    assert "row['status']" in detail
    assert "not automatically reversed or refunded" in detail
