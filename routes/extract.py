"""
Extract routes
--------------
GET  /extract/tables              — list all tables with row counts + columns
GET  /extract/tables/{table}/info — detailed info for one table
POST /extract/select/{table}      — select a table to work on
GET  /extract/selected            — which table is currently selected
GET  /extract/preview             — first N rows of selected table (raw)
"""
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
import time

from database import get_db
from state import selected_table
from schemas.response import APIResponse

router = APIRouter(prefix="/extract", tags=["1. Extract"])

RETRY_ATTEMPTS = 3
RETRY_DELAY    = 2.0   # seconds


def _execute_with_retry(db: Session, statement, params: dict = None):
    """Execute a SQL statement with automatic retry on dropped-connection errors."""
    for attempt in range(1, RETRY_ATTEMPTS + 1):
        try:
            if params:
                return db.execute(text(statement), params)
            return db.execute(text(statement))
        except OperationalError as e:
            if attempt == RETRY_ATTEMPTS:
                raise HTTPException(
                    status_code=503,
                    detail=f"Database connection lost after {RETRY_ATTEMPTS} retries. "
                           f"Check network/VPN to host 103.171.180.169. Error: {str(e)}"
                )
            db.rollback()
            time.sleep(RETRY_DELAY)


def _get_tables(db: Session) -> list[dict]:
    """Returns all user tables with row counts and column metadata."""
    rows = _execute_with_retry(db, "SHOW TABLES").fetchall()
    result = []
    for row in rows:
        tname = row[0]
        count = _execute_with_retry(db, f"SELECT COUNT(*) FROM `{tname}`").scalar()
        cols_raw = _execute_with_retry(db, f"DESCRIBE `{tname}`").fetchall()
        columns = [
            {"name": c[0], "type": c[1], "nullable": c[2], "key": c[3]}
            for c in cols_raw
        ]
        result.append({"table_name": tname, "row_count": count, "columns": columns})
    return result


@router.get("/tables", response_model=APIResponse, summary="List all tables")
def list_tables(db: Session = Depends(get_db)):
    """Returns every table in the database with its row count and column schema."""
    tables = _get_tables(db)
    return APIResponse(
        success=True,
        message=f"Found {len(tables)} tables",
        data=tables
    )


@router.get("/tables/{table}/info", response_model=APIResponse, summary="Detailed table info")
def table_info(table: str, db: Session = Depends(get_db)):
    """Returns full schema + sample stats for a single table."""
    tables = _execute_with_retry(db, "SHOW TABLES").fetchall()
    all_names = [r[0] for r in tables]
    if table not in all_names:
        raise HTTPException(status_code=404, detail=f"Table '{table}' not found")

    count   = _execute_with_retry(db, f"SELECT COUNT(*) FROM `{table}`").scalar()
    cols    = _execute_with_retry(db, f"DESCRIBE `{table}`").fetchall()
    columns = [{"name": c[0], "type": c[1], "nullable": c[2], "key": c[3]} for c in cols]

    return APIResponse(
        success=True,
        message=f"Info for table '{table}'",
        data={"table_name": table, "row_count": count, "columns": columns}
    )


@router.post("/select/{table}", response_model=APIResponse, summary="Select a table to work on")
def select_table(table: str, db: Session = Depends(get_db)):
    """
    Sets the active table for the ETL session.
    All subsequent transform and load calls will operate on this table.
    """
    tables = _execute_with_retry(db, "SHOW TABLES").fetchall()
    all_names = [r[0] for r in tables]
    if table not in all_names:
        raise HTTPException(status_code=404, detail=f"Table '{table}' not found")

    selected_table["current"] = table

    count   = _execute_with_retry(db, f"SELECT COUNT(*) FROM `{table}`").scalar()
    cols    = _execute_with_retry(db, f"DESCRIBE `{table}`").fetchall()
    columns = [{"name": c[0], "type": c[1], "nullable": c[2], "key": c[3]} for c in cols]

    return APIResponse(
        success=True,
        message=f"✅ Table '{table}' selected. Ready for ETL.",
        data={"table_name": table, "row_count": count, "columns": columns}
    )


@router.get("/selected", response_model=APIResponse, summary="Which table is selected")
def get_selected():
    """Returns the currently selected table name."""
    tname = selected_table.get("current")
    if not tname:
        return APIResponse(success=False, message="No table selected yet", data=None)
    return APIResponse(success=True, message="Current selected table", data={"table_name": tname})


@router.get("/preview", response_model=APIResponse, summary="Preview first N rows of selected table")
def preview(
    n:  int = Query(default=10, ge=1, le=500),
    db: Session = Depends(get_db)
):
    """Returns the first N raw rows of the selected table as a list of dicts."""
    tname = selected_table.get("current")
    if not tname:
        raise HTTPException(status_code=400, detail="No table selected. Call POST /extract/select/{table} first.")

    cols_raw  = _execute_with_retry(db, f"DESCRIBE `{tname}`").fetchall()
    col_names = [c[0] for c in cols_raw]
    rows      = _execute_with_retry(db, f"SELECT * FROM `{tname}` LIMIT :n", {"n": n}).fetchall()
    data = [dict(zip(col_names, row)) for row in rows]

    return APIResponse(
        success=True,
        message=f"First {len(data)} rows of '{tname}'",
        data={"table_name": tname, "columns": col_names, "rows": data}
    )
