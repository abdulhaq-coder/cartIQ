from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import re
import unicodedata

UNKNOWN_KEY = "__unknown__"
UNKNOWN_NAME = "Unknown"

_NULL_TOKENS = {"", "none", "null", "n/a", "na", "unknown", "-", "--"}

# City aliases (Urdu spellings, abbreviations, sub-areas)
_CITY_EXACT_MAP: dict[str, str] = {
    "کراچی": "Karachi",
    "khi": "Karachi",
    "karachi": "Karachi",
    "لاہور": "Lahore",
    "lhr": "Lahore",
    "lahore": "Lahore",
    "shahdara": "Lahore",
    "ملتان": "Multan",
    "mux": "Multan",
    "multan": "Multan",
    "old shuja abad rd": "Multan",
    "فیصل آباد": "Faisalabad",
    "fsd": "Faisalabad",
    "faisalabad": "Faisalabad",
    "اسلام آباد": "Islamabad",
    "isb": "Islamabad",
    "islamabad": "Islamabad",
    "راولپنڈی": "Rawalpindi",
    "rwp": "Rawalpindi",
    "rawalpindi": "Rawalpindi",
    "پشاور": "Peshawar",
    "peshawar": "Peshawar",
    "کوئٹہ": "Quetta",
    "quetta": "Quetta",
    "حیدرآباد": "Hyderabad",
    "hyderabad": "Hyderabad",
    "گوجرانوالہ": "Gujranwala",
    "gujranwala": "Gujranwala",
    "سکھر": "Sukkur",
    "sukkur": "Sukkur",
    "بہاولپور": "Bahawalpur",
    "bahawalpur": "Bahawalpur",
    "سیالکوٹ": "Sialkot",
    "sialkot": "Sialkot",
    "rahim yar khan": "Rahim Yar Khan",
    "wazirabad": "Wazirabad",
    "sahiwal": "Sahiwal",
    "shikarpur": "Shikarpur",
    "pasrur": "Pasrur",
    "narowal": "Narowal",
}

_CITY_SUBSTRING_RULES: tuple[tuple[str, str], ...] = (
    ("karachi", "Karachi"),
    ("multan", "Multan"),
    ("lahore", "Lahore"),
    ("faisalabad", "Faisalabad"),
    ("islamabad/rawalpindi", "Islamabad/Rawalpindi"),
    ("islamabad", "Islamabad"),
    ("rawalpindi", "Rawalpindi"),
    ("hyderabad", "Hyderabad"),
    ("peshawar", "Peshawar"),
    ("gujranwala", "Gujranwala"),
    ("quetta", "Quetta"),
    ("sukkur", "Sukkur"),
    ("bahawalpur", "Bahawalpur"),
)

# Display overrides for common brand spelling variations
_BRAND_PREFERRED_DISPLAY: dict[str, str] = {
    "lays": "Lay's",
    "youngs": "Young's",
    "olpers": "Olper's",
    "candyland": "Candyland",
    "k&ns": "K&N's",
    "loreal": "L'Oreal",
    "mitchells": "Mitchell's",
    "walls": "Wall's",
    "ponds": "Pond's",
    "adams": "Adam's",
    "roohafza": "Rooh Afza",
    "chaseup": "Chase Up",
    "dayfresh": "Day Fresh",
    "hellohair": "Hello Hair",
    "skinwhite": "Skin White",
    "nestleeveryday": "Nestle Everyday",
    "salmans": "Salman's",
    "delmonte": "Del Monte",
    "mothercare": "Mothercare",
    "unbranded": "Unbranded",
}

_MULTIPACK_WEIGHT_RE = re.compile(
    r"(?P<count>\d+)\s*[xX×]\s*(?P<val>\d+(?:\.\d+)?)\s*(?P<unit>kg|kgs|g|gm|gms|gram|grams|mg|ml|ltr|ltrs|liter|liters|litre|litres|l)\b",
    re.IGNORECASE,
)
_REVERSE_MULTIPACK_RE = re.compile(
    r"(?P<val>\d+(?:\.\d+)?)\s*(?P<unit>kg|kgs|g|gm|gms|gram|grams|mg|ml|ltr|ltrs|liter|liters|litre|litres|l)\s*[xX×]\s*(?P<count>\d+)\b",
    re.IGNORECASE,
)
_SIMPLE_SIZE_RE = re.compile(
    r"^(?P<val>\d+(?:\.\d+)?)\s*(?P<unit>kg|kgs|g|gm|gms|gram|grams|mg|ml|ltr|ltrs|liter|liters|litre|litres|l)\.?$",
    re.IGNORECASE,
)
_COUNT_SIZE_RE = re.compile(
    r"^(?P<val>\d+)\s*(?:'s|s|pc|pcs|pack|packs|box|boxes|rolls|roll|tabs|caps|ply|sheets)\b",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class ParsedSize:
    normalized_key: str
    display_name: str
    unit_type: str               # weight | volume | count | other
    numeric_value: Decimal | None
    unit: str | None
    base_kg_or_l: Decimal | None


def _strip_accents(text: str) -> str:
    decomposed = unicodedata.normalize("NFKD", text)
    return "".join(ch for ch in decomposed if not unicodedata.combining(ch))


def _collapse_spaces(text: str) -> str:
    return re.sub(r"\s+", " ", text.strip())


def normalize_simple_key(raw: str | None) -> tuple[str, str]:
    """Generic whitespace + lowercase normalization returning (key, display_name)."""
    if raw is None:
        return UNKNOWN_KEY, UNKNOWN_NAME
    cleaned = _collapse_spaces(str(raw))
    if cleaned.lower() in _NULL_TOKENS:
        return UNKNOWN_KEY, UNKNOWN_NAME
    ascii_key = _strip_accents(cleaned).lower()
    return ascii_key, cleaned


def normalize_city(raw_city: str | None) -> tuple[str, str]:
    """Normalize Pakistani city names (handles Urdu script, typos, neighborhoods)."""
    if raw_city is None:
        return UNKNOWN_KEY, UNKNOWN_NAME
    cleaned = _collapse_spaces(str(raw_city))
    if not cleaned or cleaned.lower() in _NULL_TOKENS:
        return UNKNOWN_KEY, UNKNOWN_NAME

    # Direct lookup first (handles Urdu script before accent-stripping)
    lower_raw = cleaned.lower()
    if lower_raw in _CITY_EXACT_MAP:
        canonical = _CITY_EXACT_MAP[lower_raw]
        return canonical.lower(), canonical

    ascii_lower = _strip_accents(cleaned).lower()
    if ascii_lower in _CITY_EXACT_MAP:
        canonical = _CITY_EXACT_MAP[ascii_lower]
        return canonical.lower(), canonical

    # Neighborhood/area strings like "Mehmoodabad Karachi" -> "Karachi"
    for needle, canonical in _CITY_SUBSTRING_RULES:
        if needle in ascii_lower:
            return canonical.lower(), canonical

    display = " ".join(w.capitalize() for w in _strip_accents(cleaned).split())
    return display.lower(), display


def normalize_brand(raw_brand: str | None) -> tuple[str, str, bool]:
    """Normalize brand names, merging apostrophe/spacing duplicates."""
    if raw_brand is None:
        return UNKNOWN_KEY, UNKNOWN_NAME, True
    cleaned = _collapse_spaces(str(raw_brand))
    if not cleaned or cleaned.lower() in _NULL_TOKENS:
        return UNKNOWN_KEY, UNKNOWN_NAME, True

    ascii_clean = _strip_accents(cleaned)
    # Remove apostrophes, hyphens, periods, and spaces for canonical matching
    canonical_key = re.sub(r"[\s'\-\.`]+", "", ascii_clean).lower()
    if not canonical_key or canonical_key in _NULL_TOKENS:
        return UNKNOWN_KEY, UNKNOWN_NAME, True

    is_unbranded = canonical_key in {"unbranded", "generic", "local", "nobrand"}
    display = _BRAND_PREFERRED_DISPLAY.get(canonical_key, cleaned)
    return canonical_key, display, is_unbranded


def normalize_category(raw_cat: str | None) -> tuple[str, str]:
    """Normalize category name returning (normalized_key, display_name)."""
    return normalize_simple_key(raw_cat)


def _format_decimal_label(val: Decimal) -> str:
    normalized = val.normalize()
    text = format(normalized, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text


def _convert_unit(val: Decimal, raw_unit: str) -> tuple[str, Decimal, str, Decimal]:
    """Convert raw weight/volume to standardized display & base_kg_or_l."""
    u = raw_unit.lower()
    if u in {"mg"}:
        kg = val / Decimal("1000000")
        return "weight", val, "mg", kg
    if u in {"g", "gm", "gms", "gram", "grams"}:
        kg = val / Decimal("1000")
        if val >= Decimal("1000") and (val % Decimal("1000") == 0):
            return "weight", val / Decimal("1000"), "kg", kg
        return "weight", val, "g", kg
    if u in {"kg", "kgs"}:
        return "weight", val, "kg", val
    if u in {"ml"}:
        liters = val / Decimal("1000")
        if val >= Decimal("1000") and (val % Decimal("1000") == 0):
            return "volume", val / Decimal("1000"), "l", liters
        return "volume", val, "ml", liters
    # Liters
    return "volume", val, "l", val


def parse_size(raw_size: str | None) -> ParsedSize:
    """Parse pack size text into standardized label + base KG/Liter weight."""
    if raw_size is None:
        return ParsedSize(UNKNOWN_KEY, UNKNOWN_NAME, "other", None, None, None)
    cleaned = _collapse_spaces(str(raw_size))
    if not cleaned or cleaned.lower() in _NULL_TOKENS:
        return ParsedSize(UNKNOWN_KEY, UNKNOWN_NAME, "other", None, None, None)

    # 1. Multipacks like "5x100g" or "130g x 3"
    m = _MULTIPACK_WEIGHT_RE.search(cleaned) or _REVERSE_MULTIPACK_RE.search(cleaned)
    if m:
        try:
            count = Decimal(m.group("count"))
            val = Decimal(m.group("val")) * count
            unit_type, std_val, std_unit, base_val = _convert_unit(val, m.group("unit"))
            label = f"{_format_decimal_label(std_val)}{std_unit}"
            return ParsedSize(
                normalized_key=label.lower(),
                display_name=label,
                unit_type=unit_type,
                numeric_value=std_val,
                unit=std_unit,
                base_kg_or_l=base_val.quantize(Decimal("0.000001")),
            )
        except InvalidOperation:
            pass

    # 2. Single weight/volume like "100gm", "1 KG", "500ML", "1Ltr"
    m = _SIMPLE_SIZE_RE.match(cleaned)
    if m:
        try:
            val = Decimal(m.group("val"))
            unit_type, std_val, std_unit, base_val = _convert_unit(val, m.group("unit"))
            label = f"{_format_decimal_label(std_val)}{std_unit}"
            return ParsedSize(
                normalized_key=label.lower(),
                display_name=label,
                unit_type=unit_type,
                numeric_value=std_val,
                unit=std_unit,
                base_kg_or_l=base_val.quantize(Decimal("0.000001")),
            )
        except InvalidOperation:
            pass

    # 3. Bare "KG" or "Ltr"
    lower_c = cleaned.lower()
    if lower_c in {"kg", "1kg", "per kg"}:
        return ParsedSize("1kg", "1kg", "weight", Decimal("1"), "kg", Decimal("1.000000"))
    if lower_c in {"l", "ltr", "liter", "litre"}:
        return ParsedSize("1l", "1l", "volume", Decimal("1"), "l", Decimal("1.000000"))

    # 4. Count-based sizes like "10'S", "1pc", "24's Box"
    m = _COUNT_SIZE_RE.match(cleaned)
    if m:
        key = re.sub(r"\s+", " ", cleaned.lower())
        return ParsedSize(
            normalized_key=key,
            display_name=cleaned,
            unit_type="count",
            numeric_value=Decimal(m.group("val")),
            unit="pcs",
            base_kg_or_l=None,
        )

    # 5. Fallback raw size label (e.g. "Large", "Medium", "150X2 Ply")
    key = _strip_accents(cleaned).lower()
    return ParsedSize(
        normalized_key=key,
        display_name=cleaned,
        unit_type="other",
        numeric_value=None,
        unit=None,
        base_kg_or_l=None,
    )


def detect_qty_anomaly(
    quantity: Decimal,
    unit_price: Decimal,
    discount: Decimal,
    total_price: Decimal,
) -> tuple[Decimal, bool]:
    """Fix quantity outliers where line total does not match qty * unit_price."""
    if quantity <= 0:
        return Decimal("1"), True

    if (
        quantity > Decimal("1")
        and unit_price > 0
        and total_price > 0
        and (quantity * unit_price - discount) > (total_price * Decimal("2.5"))
    ):
        implied = ((total_price + discount) / unit_price).quantize(Decimal("0.001"))
        if implied <= 0:
            implied = Decimal("1")
        return implied, True

    return quantity, False
