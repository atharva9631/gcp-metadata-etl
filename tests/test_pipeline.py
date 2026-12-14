"""End-to-end tests for the metadata-driven medallion pipeline.

Run two ways:
    pytest tests/ -q          # if pytest is installed
    python tests/test_pipeline.py   # plain-python runner (always works)

The tests recompute the pipeline from the checked-in demo data and assert on
the exact SCD-2 versions and the Gold aggregates, so any silent drift in the
transform logic is caught.
"""

import os
import sys

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from src.metadata import Source, load  # noqa: E402
from src.pipeline import (  # noqa: E402
    OPEN_END,
    Warehouse,
    clean_source,
    load_bronze,
    run_pipeline,
    run_validation,
)

META_PATH = os.path.join(_ROOT, "metadata", "tables.yml")


def _run() -> tuple:
    """Run the full pipeline once; return (metadata, warehouse, report)."""
    meta = load(META_PATH)
    wh = Warehouse()
    report = run_pipeline(meta, wh, base_dir=_ROOT)
    return meta, wh, report


# ---------------------------------------------------------------------------
# SCD-2
# ---------------------------------------------------------------------------

def test_scd2_row_count():
    _, wh, _ = _run()
    rows = wh.get("customers_scd2")
    assert len(rows) == 6, f"expected 6 SCD-2 rows, got {len(rows)}"


def test_scd2_c103_two_versions():
    _, wh, _ = _run()
    by_key = {}
    for r in wh.get("customers_scd2"):
        by_key.setdefault(r["cust_id"], []).append(r)
    assert len(by_key["C103"]) == 2
    v1, v2 = sorted(by_key["C103"], key=lambda r: r["version"])
    assert v1["country"] == "Ireland" and v1["is_active"] == 0
    assert v2["country"] == "Germany" and v2["is_active"] == 1
    # the closed version ends the day before the new one opens
    assert v1["valid_to"] == "2026-11-30"
    assert v2["valid_from"] == "2026-12-01"


def test_scd2_new_key_active():
    _, wh, _ = _run()
    by_key = {}
    for r in wh.get("customers_scd2"):
        by_key.setdefault(r["cust_id"], []).append(r)
    assert len(by_key["C105"]) == 1
    assert by_key["C105"][0]["is_active"] == 1
    assert by_key["C105"][0]["valid_to"] == OPEN_END


def test_scd2_single_version_unchanged():
    _, wh, _ = _run()
    by_key = {}
    for r in wh.get("customers_scd2"):
        by_key.setdefault(r["cust_id"], []).append(r)
    for key in ("C101", "C102", "C104"):
        assert len(by_key[key]) == 1
        assert by_key[key][0]["is_active"] == 1


# ---------------------------------------------------------------------------
# Gold: temporal revenue
# ---------------------------------------------------------------------------

def test_temporal_revenue_by_country():
    _, wh, _ = _run()
    rows = {r["country"]: r["revenue"] for r in wh.get("revenue_by_country_month")}
    expected = {
        "India": 579.23,
        "China": 584.75,
        "Ireland": 449.00,
        "Germany": 119.96,
        "Brazil": 150.00,
    }
    assert rows == expected, f"country revenue mismatch: {rows} != {expected}"


def test_temporal_revenue_excludes_cancelled():
    """O003 (CANCELLED, 329.99) must not appear in any revenue total."""
    _, wh, _ = _run()
    total = sum(r["revenue"] for r in wh.get("revenue_by_country_month"))
    # 1882.94 is the sum with the cancelled order excluded.
    assert abs(total - 1882.94) < 0.01, f"total {total} (cancelled order leaked in?)"


# ---------------------------------------------------------------------------
# Gold: category summary
# ---------------------------------------------------------------------------

def test_category_summary():
    _, wh, _ = _run()
    rows = {r["category"]: (r["revenue"], r["orders"]) for r in wh.get("orders_by_category")}
    expected = {"Office": (1476.94, 5), "Peripherals": (406.00, 4)}
    assert rows == expected, f"category summary mismatch: {rows} != {expected}"


# ---------------------------------------------------------------------------
# Cleaning behaviour
# ---------------------------------------------------------------------------

def test_status_normalization():
    _, wh, _ = _run()
    statuses = {r["status"] for r in wh.get("orders_clean")}
    # every status is upper-cased and trimmed (input had "shipped" and "  SHIPPED")
    assert statuses == {"SHIPPED", "DELIVERED", "CANCELLED"}, statuses


def test_computed_extended_amount():
    _, wh, _ = _run()
    by_id = {r["order_id"]: r for r in wh.get("orders_clean")}
    # O005: 3 * 45.25 = 135.75
    assert abs(by_id["O005"]["extended_amount"] - 135.75) < 1e-9
    # O006: 2 * 199.50 = 399.00
    assert abs(by_id["O006"]["extended_amount"] - 399.00) < 1e-9


def test_rejected_rows_are_dropped():
    """A row whose quantity is below the recipe minimum must not reach Silver."""
    wh = Warehouse()
    src = Source(
        name="orders",
        type="file",
        path="data/orders.csv",
        silver_table="orders_clean",
        clean={
            "primary_key": "order_id",
            "numeric_columns": ["quantity", "unit_price"],
            "int_columns": ["quantity"],
            "min_values": {"quantity": 1},
            "computed": [{"name": "extended_amount", "expr": "quantity * unit_price", "round": 2}],
        },
    )
    wh.put("bronze.orders", [
        {"order_id": "O1", "quantity": "2", "unit_price": "10.00"},
        {"order_id": "O2", "quantity": "0", "unit_price": "10.00"},  # rejected
    ])
    clean_source(src, None, wh)
    ids = [r["order_id"] for r in wh.get("orders_clean")]
    assert ids == ["O1"], f"zero-quantity row not rejected: {ids}"


# ---------------------------------------------------------------------------
# Validation / failure detection
# ---------------------------------------------------------------------------

def test_validation_all_pass_on_good_data():
    meta, _, report = _run()
    assert report["ok"], f"pipeline should be green: {report['checks']}"
    assert report["checks_passed"] == report["checks_total"]


def test_validation_catches_bad_data():
    """Inject an orphan FK + a null and confirm the validator goes red."""
    meta = load(META_PATH)
    wh = Warehouse()
    load_bronze(meta, wh, _ROOT)
    # build the silver tables the checks reference
    from src.pipeline import build_silver
    build_silver(meta, wh, _ROOT)
    # tamper: drop a product so an order's FK becomes an orphan, null a key
    wh.put("products", [r for r in wh.get("products") if r.get("product_id") != "P001"])
    bad = dict(wh.get("orders_clean")[0])
    bad["order_id"] = None
    wh.put("orders_clean", [bad] + wh.get("orders_clean")[1:])

    results = run_validation(meta, wh)
    failed = [r for r in results if not r.passed]
    assert failed, "validator should fail on the injected bad data"
    # the referential-integrity check on product_id should be among the failures
    assert any(
        r.check.get("type") == "referential_integrity" and r.check.get("column") == "product_id"
        for r in failed
    ), "orphan FK was not detected"


# ---------------------------------------------------------------------------
# Plain-python runner (no pytest required)
# ---------------------------------------------------------------------------

def main() -> int:
    import traceback
    tests = sorted(
        (name, obj) for name, obj in globals().items()
        if name.startswith("test_") and callable(obj)
    )
    failures = []
    for name, fn in tests:
        try:
            fn()
            print(f"  PASS  {name}")
        except Exception:
            failures.append(name)
            print(f"  FAIL  {name}")
            traceback.print_exc()
    print(f"\n{len(tests) - len(failures)}/{len(tests)} tests passed")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
