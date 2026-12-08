from decimal import Decimal
import pytest

from transforms.normalizers import (
    UNKNOWN_KEY,
    UNKNOWN_NAME,
    detect_qty_anomaly,
    normalize_brand,
    normalize_city,
    normalize_simple_key,
    parse_size,
)


@pytest.mark.parametrize(
    "raw, expected_key, expected_name",
    [
        ("Karachi", "karachi", "Karachi"),
        ("KHI", "karachi", "Karachi"),
        ("کراچی", "karachi", "Karachi"),
        ("لاہور", "lahore", "Lahore"),
        ("Shahdara", "lahore", "Lahore"),
        ("Mehmoodabad Karachi", "karachi", "Karachi"),
        ("  FSD  ", "faisalabad", "Faisalabad"),
        ("Islamabad/Rawalpindi", "islamabad/rawalpindi", "Islamabad/Rawalpindi"),
        ("multan cantt", "multan", "Multan"),
        (
            "Shop No#، رحمان ہايیٹس، Plot ستیانہ روڈ، عثمان اباد Block B پیپلز کالونی نمبر۱، فیصل اباد",
            "faisalabad",
            "Faisalabad",
        ),
        ("فیصل آباد", "faisalabad", "Faisalabad"),
        ("جناح روڈ، کوئٹہ", "quetta", "Quetta"),
        ("گلبرگ، لاھور", "lahore", "Lahore"),
        ("جی 9 مرکز، اسلام اباد", "islamabad", "Islamabad"),
        ("حیدر آباد", "hyderabad", "Hyderabad"),
        ("سکھر", "sukkur", "Sukkur"),
        ("Multan Road, Lahore", "lahore", "Lahore"),
        ("Karachi Company, G-9 Markaz, Islamabad", "islamabad", "Islamabad"),
        ("Lahore Road, Faisalabad", "faisalabad", "Faisalabad"),
        (None, UNKNOWN_KEY, UNKNOWN_NAME),
        ("", UNKNOWN_KEY, UNKNOWN_NAME),
        ("N/A", UNKNOWN_KEY, UNKNOWN_NAME),
    ],
)
def test_normalize_city(raw, expected_key, expected_name):
    assert normalize_city(raw) == (expected_key, expected_name)


@pytest.mark.parametrize(
    "raw, expected_key, expected_name, expected_unbranded",
    [
        ("Lay's", "lays", "Lay's", False),
        ("Lays", "lays", "Lay's", False),
        ("Olpers", "olpers", "Olper's", False),
        ("K&N's", "k&ns", "K&N's", False),
        ("K&Ns", "k&ns", "K&N's", False),
        ("Rooh Afza", "roohafza", "Rooh Afza", False),
        ("RoohAfza", "roohafza", "Rooh Afza", False),
        ("Unbranded", "unbranded", "Unbranded", True),
        ("Local", "local", "Local", True),
        (None, UNKNOWN_KEY, UNKNOWN_NAME, True),
        ("--", UNKNOWN_KEY, UNKNOWN_NAME, True),
    ],
)
def test_normalize_brand(raw, expected_key, expected_name, expected_unbranded):
    assert normalize_brand(raw) == (expected_key, expected_name, expected_unbranded)


def test_normalize_simple_key():
    assert normalize_simple_key("  Cooking   Oil ") == ("cooking oil", "Cooking Oil")
    assert normalize_simple_key("null") == (UNKNOWN_KEY, UNKNOWN_NAME)
    assert normalize_simple_key(None) == (UNKNOWN_KEY, UNKNOWN_NAME)


@pytest.mark.parametrize(
    "raw, key, unit_type, base",
    [
        ("500gm", "500g", "weight", Decimal("0.500000")),
        ("1000g", "1kg", "weight", Decimal("1.000000")),
        ("1 KG", "1kg", "weight", Decimal("1.000000")),
        ("1000ML", "1l", "volume", Decimal("1.000000")),
        ("1.5 Ltr", "1.5l", "volume", Decimal("1.500000")),
        ("5x100g", "500g", "weight", Decimal("0.500000")),
        ("130g x 3", "390g", "weight", Decimal("0.390000")),
        ("KG", "1kg", "weight", Decimal("1.000000")),
        ("Ltr", "1l", "volume", Decimal("1.000000")),
    ],
)
def test_parse_size_weight_and_volume(raw, key, unit_type, base):
    parsed = parse_size(raw)
    assert parsed.normalized_key == key
    assert parsed.unit_type == unit_type
    assert parsed.base_kg_or_l == base


def test_parse_size_count_fallback_and_null():
    count_sz = parse_size("10'S")
    assert count_sz.unit_type == "count"
    assert count_sz.numeric_value == Decimal("10")
    assert count_sz.unit == "pcs"

    other_sz = parse_size("Large")
    assert other_sz.normalized_key == "large"
    assert other_sz.unit_type == "other"
    assert other_sz.base_kg_or_l is None

    empty_sz = parse_size(None)
    assert empty_sz.normalized_key == UNKNOWN_KEY
    assert empty_sz.display_name == UNKNOWN_NAME


def test_detect_qty_anomaly_normal():
    eff_qty, flagged = detect_qty_anomaly(
        Decimal("3"), Decimal("200"), Decimal("0"), Decimal("600")
    )
    assert eff_qty == Decimal("3")
    assert flagged is False


def test_detect_qty_anomaly_zero_quantity():
    eff_qty, flagged = detect_qty_anomaly(
        Decimal("0"), Decimal("100"), Decimal("0"), Decimal("100")
    )
    assert eff_qty == Decimal("1")
    assert flagged is True


def test_detect_qty_anomaly_ocr_outlier():
    eff_qty, flagged = detect_qty_anomaly(
        Decimal("3200"), Decimal("200"), Decimal("0"), Decimal("600")
    )
    assert eff_qty == Decimal("3.000")
    assert flagged is True


def test_detect_qty_anomaly_with_discount():
    eff_qty, flagged = detect_qty_anomaly(
        Decimal("500"), Decimal("100"), Decimal("50"), Decimal("150")
    )
    assert eff_qty == Decimal("2.000")
    assert flagged is True

    # Normal discounted purchase should not be flagged
    eff_qty2, flagged2 = detect_qty_anomaly(
        Decimal("2"), Decimal("100"), Decimal("50"), Decimal("150")
    )
    assert eff_qty2 == Decimal("2")
    assert flagged2 is False
