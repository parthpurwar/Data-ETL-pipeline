"""
clean_basic.py
--------------
Generic, column-type-aware cleaning functions.
Each function gets a raw value and returns a cleaned value (or None).

CLEANING_STEPS maps a logical step name → cleaning function.
The pipeline detects which columns exist in the selected table and applies
whichever steps match by column name pattern.
"""
import re
import logging
from typing import Any

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────────────────────
# Individual cleaning functions
# ─────────────────────────────────────────────────────────────────────────────

def clean_name(value: Any) -> str | None:
    """Title-case, strip whitespace. Returns None if empty."""
    if not value or not str(value).strip():
        return None
    return str(value).strip().title()


def clean_email(value: Any) -> str | None:
    """Lowercase, strip, validate basic pattern."""
    if not value or not str(value).strip():
        return None
    cleaned = str(value).strip().lower()
    if re.match(r"^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+$", cleaned):
        return cleaned
    return None


def clean_phone(value: Any) -> str | None:
    """Strip non-digits, normalise to 10 digits."""
    if not value or not str(value).strip():
        return None
    digits = re.sub(r"\D", "", str(value))
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    return digits if len(digits) == 10 else None


def clean_age(value: Any) -> int | None:
    """Parse to int, validate 1–149."""
    if value is None or str(value).strip() == "":
        return None
    try:
        age = int(float(str(value).strip()))
        return age if 0 < age < 150 else None
    except (ValueError, TypeError):
        return None


def clean_salary(value: Any) -> float | None:
    """Strip currency symbols/commas, parse to float."""
    if value is None or str(value).strip() == "":
        return None
    stripped = re.sub(r"[^\d.]", "", str(value).strip())
    try:
        s = float(stripped)
        return s if s >= 0 else None
    except (ValueError, TypeError):
        return None


def clean_text(value: Any) -> str | None:
    """Generic text: strip whitespace, return None if empty."""
    if value is None:
        return None
    cleaned = str(value).strip()
    return cleaned if cleaned else None


def clean_numeric(value: Any) -> float | None:
    """Generic numeric: strip and parse."""
    if value is None or str(value).strip() == "":
        return None
    try:
        return float(str(value).strip())
    except (ValueError, TypeError):
        return None


def clean_date(value: Any) -> str | None:
    """Strip whitespace from date strings (format preserved)."""
    if value is None:
        return None
    cleaned = str(value).strip()
    return cleaned if cleaned else None


# ─────────────────────────────────────────────────────────────────────────────
# Step registry  —  name → function
# ─────────────────────────────────────────────────────────────────────────────
CLEANING_STEPS: dict[str, callable] = {
    "name":    clean_name,
    "email":   clean_email,
    "phone":   clean_phone,
    "age":     clean_age,
    "salary":  clean_salary,
    "text":    clean_text,
    "numeric": clean_numeric,
    "date":    clean_date,
}


# ─────────────────────────────────────────────────────────────────────────────
# Column → step matcher
# Maps a column name to the best cleaning function automatically.
# ─────────────────────────────────────────────────────────────────────────────
def infer_step_for_column(col_name: str, col_type: str) -> str:
    """
    Given a column name and SQL type, return the most appropriate step name.
    Falls back to 'text' or 'numeric' based on SQL type.
    """
    name = col_name.lower()

    # Keyword-based matches
    if any(k in name for k in ("name", "fname", "lname", "first_name", "last_name", "full_name")):
        return "name"
    if "email" in name or "mail" in name:
        return "email"
    if any(k in name for k in ("phone", "mobile", "cell", "contact")):
        return "phone"
    if "age" in name:
        return "age"
    if any(k in name for k in ("salary", "wage", "income", "pay", "amount", "price", "cost", "revenue")):
        return "salary"
    if any(k in name for k in ("date", "time", "dob", "birth", "created", "updated")):
        return "date"

    # Fall back on SQL type
    col_type_lower = col_type.lower()
    if any(t in col_type_lower for t in ("int", "float", "double", "decimal", "numeric")):
        return "numeric"
    return "text"
