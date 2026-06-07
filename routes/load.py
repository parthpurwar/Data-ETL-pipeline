"""
Load routes
-----------
GET /load/verify          — side-by-side raw vs cleaned for selected table
GET /load/cleaned         — paginated cleaned rows
GET /load/summary         — fill-rate % per cleaned column
GET /load/cleaned/{pk}    — single cleaned row by PK value
"""
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session
from sqlalchemy import text

from database import get_db
from state import selected_table
from schemas.response import APIResponse

router = APIRouter(prefix="/load", tags=["3. Load"])


def _cleaned_columns(table: str, db: Session) -> list[str]:
    """Returns all `cleaned_*` column names for a table."""
    cols = db.execute(text(f"DESCRIBE `{table}`")).fetchall()
    return [c[0] for c in cols if c[0].startswith("cleaned_")]


def _all_columns(table: str, db: Session) -> list[str]:
    cols = db.execute(text(f"DESCRIBE `{table}`")).fetchall()
    return [c[0] for c in cols]


def _pk_col(table: str, db: Session) -> str:
    cols = db.execute(text(f"DESCRIBE `{table}`")).fetchall()
    for col in cols:
        if col[3] == "PRI":
            return col[0]
    raise HTTPException(status_code=500, detail=f"No PK on table '{table}'")


@router.get("/verify", response_model=APIResponse, summary="Side-by-side raw vs cleaned preview")
def verify(
    n:  int = Query(default=20, ge=1, le=500),
    db: Session = Depends(get_db)
):
    """
    Returns N rows showing every raw column next to its cleaned counterpart.
    Only shows columns that have a matching `cleaned_*` column.
    """
    tname = selected_table.get("current")
    if not tname:
        raise HTTPException(status_code=400, detail="No table selected.")

    all_cols     = _all_columns(tname, db)
    cleaned_cols = _cleaned_columns(tname, db)
    if not cleaned_cols:
        raise HTTPException(status_code=400, detail="No cleaned columns yet. Run POST /transform/run first.")

    # Pairs: (raw_col, cleaned_col)
    pairs = []
    for cc in cleaned_cols:
        raw_col = cc.replace("cleaned_", "", 1)
        if raw_col in all_cols:
            pairs.append((raw_col, cc))

    pk = _pk_col(tname, db)
    select_cols = ", ".join([f"`{pk}`"] + [f"`{r}`, `{c}`" for r, c in pairs])
    rows = db.execute(text(f"SELECT {select_cols} FROM `{tname}` LIMIT :n"), {"n": n}).fetchall()

    comparison = []
    for row in rows:
        entry = {pk: row[0]}
        idx = 1
        for raw_col, cleaned_col in pairs:
            entry[raw_col]     = row[idx]
            entry[cleaned_col] = row[idx + 1]
            idx += 2
        comparison.append(entry)

    return APIResponse(
        success=True,
        message=f"Side-by-side for {len(comparison)} rows of '{tname}'",
        data={"table": tname, "pairs": [(r, c) for r, c in pairs], "rows": comparison}
    )


@router.get("/cleaned", response_model=APIResponse, summary="Get cleaned rows (paginated)")
def get_cleaned_rows(
    limit:  int = Query(default=100, ge=1, le=10000),
    offset: int = Query(default=0,   ge=0),
    db:     Session = Depends(get_db)
):
    """
    Returns cleaned rows (where is_cleaned = 1) with all columns.
    Paginate using `limit` and `offset`.
    """
    tname = selected_table.get("current")
    if not tname:
        raise HTTPException(status_code=400, detail="No table selected.")

    all_cols = _all_columns(tname, db)

    # Check if is_cleaned column exists
    has_is_cleaned = "is_cleaned" in all_cols
    where = "WHERE `is_cleaned` = 1" if has_is_cleaned else ""

    total = db.execute(text(f"SELECT COUNT(*) FROM `{tname}` {where}")).scalar()
    rows  = db.execute(
        text(f"SELECT * FROM `{tname}` {where} LIMIT :lim OFFSET :off"),
        {"lim": limit, "off": offset}
    ).fetchall()

    data = [dict(zip(all_cols, row)) for row in rows]

    return APIResponse(
        success=True,
        message=f"Fetched {len(data)} cleaned rows (total cleaned: {total})",
        data={"table": tname, "total": total, "limit": limit, "offset": offset, "rows": data}
    )


@router.get("/summary", response_model=APIResponse, summary="Fill-rate % per cleaned column")
def summary(db: Session = Depends(get_db)):
    """
    For each `cleaned_*` column, returns what % of rows have a non-null cleaned value.
    Helps you see data quality at a glance after the ETL run.
    """
    tname = selected_table.get("current")
    if not tname:
        raise HTTPException(status_code=400, detail="No table selected.")

    cleaned_cols = _cleaned_columns(tname, db)
    if not cleaned_cols:
        raise HTTPException(status_code=400, detail="No cleaned columns found. Run transform first.")

    total = db.execute(text(f"SELECT COUNT(*) FROM `{tname}`")).scalar()
    if total == 0:
        return APIResponse(success=False, message="Table is empty", data=None)

    fill_rates = {}
    for col in cleaned_cols:
        non_null = db.execute(
            text(f"SELECT COUNT(*) FROM `{tname}` WHERE `{col}` IS NOT NULL")
        ).scalar()
        fill_rates[col] = {"non_null": non_null, "fill_rate_pct": round(non_null / total * 100, 2)}

    return APIResponse(
        success=True,
        message=f"Data quality summary for '{tname}' ({total} total rows)",
        data={"table": tname, "total_rows": total, "fill_rates": fill_rates}
    )


@router.get("/cleaned/{pk_value}", response_model=APIResponse, summary="Get single cleaned row by PK")
def get_cleaned_row(pk_value: str, db: Session = Depends(get_db)):
    """Returns a single cleaned row by its primary key value."""
    tname = selected_table.get("current")
    if not tname:
        raise HTTPException(status_code=400, detail="No table selected.")

    pk      = _pk_col(tname, db)
    all_cols = _all_columns(tname, db)
    row     = db.execute(
        text(f"SELECT * FROM `{tname}` WHERE `{pk}` = :pk"),
        {"pk": pk_value}
    ).fetchone()

    if not row:
        raise HTTPException(status_code=404, detail=f"Row with {pk}={pk_value} not found")

    return APIResponse(
        success=True,
        message="Row found",
        data=dict(zip(all_cols, row))
    )
