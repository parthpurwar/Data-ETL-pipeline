"""
Transform routes
----------------
GET  /transform/plan              — auto-detect which cleaning steps apply to selected table
POST /transform/run               — run ETL in chunks of 50 000 rows (background task)
GET  /transform/job/{job_id}      — poll job progress
GET  /transform/jobs              — list all jobs
POST /transform/run-step/{step}   — run a single named step on selected table
GET  /transform/steps             — list all available steps
"""
import uuid
import threading
import logging
from fastapi import APIRouter, Depends, HTTPException, BackgroundTasks, Query
from sqlalchemy.orm import Session
from sqlalchemy import text

from database import get_db, get_connection
from state import selected_table, jobs
from schemas.response import APIResponse, TransformRequest
from cleaning.clean_basic import CLEANING_STEPS, infer_step_for_column

router  = APIRouter(prefix="/transform", tags=["2. Transform"])
logger  = logging.getLogger(__name__)

CHUNK_SIZE = 50_000


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

def _get_table_meta(table: str, db: Session) -> dict:
    """Returns {col_name: {type, step}} for a table, skipping PK columns."""
    cols_raw = db.execute(text(f"DESCRIBE `{table}`")).fetchall()
    meta = {}
    for col in cols_raw:
        cname, ctype, _, key, *_ = col
        if key == "PRI":
            continue   # skip primary key
        step = infer_step_for_column(cname, ctype)
        meta[cname] = {"type": ctype, "step": step}
    return meta


def _get_pk(table: str, db: Session) -> str:
    """Returns the primary key column name for a table."""
    cols = db.execute(text(f"DESCRIBE `{table}`")).fetchall()
    for col in cols:
        if col[3] == "PRI":
            return col[0]
    raise ValueError(f"No primary key found on table '{table}'")


def _ensure_cleaned_columns(table: str, col_meta: dict, conn) -> list[str]:
    """
    For every column in col_meta, ensures a corresponding `cleaned_<col>`
    column exists in the table. Returns list of (raw_col, cleaned_col) pairs.
    """
    cursor  = conn.cursor()
    cursor.execute(f"DESCRIBE `{table}`")
    existing = {row[0] for row in cursor.fetchall()}
    cursor.close()

    pairs = []
    cursor = conn.cursor()
    for col_name, info in col_meta.items():
        cleaned_col = f"cleaned_{col_name}"
        if cleaned_col not in existing:
            # Determine SQL type for cleaned column
            raw_type = info["type"].lower()
            if "int" in raw_type:
                sql_type = "BIGINT"
            elif any(t in raw_type for t in ("float", "double", "decimal")):
                sql_type = "DOUBLE"
            else:
                sql_type = "TEXT"
            cursor.execute(f"ALTER TABLE `{table}` ADD COLUMN `{cleaned_col}` {sql_type} NULL")
            conn.commit()
            logger.info(f"Added column {cleaned_col} ({sql_type}) to {table}")
        pairs.append((col_name, f"cleaned_{col_name}", info["step"]))

    cursor.close()
    return pairs   # [(raw_col, cleaned_col, step_name), ...]


def _run_etl_job(job_id: str, table: str, col_pairs: list, pk_col: str):
    """
    Background thread: processes the table in chunks of CHUNK_SIZE rows.
    Updates jobs[job_id] as it goes.
    """
    conn   = get_connection()
    cursor = conn.cursor()

    try:
        jobs[job_id]["status"] = "running"

        # Total rows
        cursor.execute(f"SELECT COUNT(*) FROM `{table}`")
        total = cursor.fetchone()[0]
        jobs[job_id]["total_rows"]    = total
        jobs[job_id]["chunks_total"]  = (total // CHUNK_SIZE) + (1 if total % CHUNK_SIZE else 0)

        offset = 0
        processed = 0
        chunk_num = 0

        while offset < total:
            # Fetch chunk
            cols_select = ", ".join([f"`{pk_col}`"] + [f"`{r}`" for r, _, _ in col_pairs])
            cursor.execute(
                f"SELECT {cols_select} FROM `{table}` LIMIT %s OFFSET %s",
                (CHUNK_SIZE, offset)
            )
            rows = cursor.fetchall()
            if not rows:
                break

            # Build UPDATE statements for this chunk
            update_cursor = conn.cursor()
            for row in rows:
                pk_val   = row[0]
                raw_vals = row[1:]
                set_parts = []
                values    = []

                for i, (raw_col, cleaned_col, step_name) in enumerate(col_pairs):
                    clean_fn   = CLEANING_STEPS[step_name]
                    cleaned_v  = clean_fn(raw_vals[i])
                    set_parts.append(f"`{cleaned_col}` = %s")
                    values.append(cleaned_v)

                set_parts.append("`is_cleaned` = 1")
                values.append(pk_val)
                sql = f"UPDATE `{table}` SET {', '.join(set_parts)} WHERE `{pk_col}` = %s"
                update_cursor.execute(sql, values)

            conn.commit()
            update_cursor.close()

            processed  += len(rows)
            chunk_num  += 1
            offset     += CHUNK_SIZE

            jobs[job_id]["processed_rows"] = processed
            jobs[job_id]["chunks_done"]    = chunk_num
            logger.info(f"[{job_id}] chunk {chunk_num}: {processed}/{total} rows done")

        jobs[job_id]["status"]         = "done"
        jobs[job_id]["processed_rows"] = processed
        logger.info(f"[{job_id}] ETL complete — {processed} rows processed")

    except Exception as e:
        jobs[job_id]["status"] = "failed"
        jobs[job_id]["error"]  = str(e)
        logger.error(f"[{job_id}] ETL failed: {e}")
    finally:
        cursor.close()
        conn.close()


# ─────────────────────────────────────────────────────────────────────────────
# Routes
# ─────────────────────────────────────────────────────────────────────────────

@router.get("/plan", response_model=APIResponse, summary="Auto-detect cleaning plan for selected table")
def get_plan(db: Session = Depends(get_db)):
    """
    Inspects the selected table's columns and returns which cleaning step
    will be applied to each column, before you actually run anything.
    """
    tname = selected_table.get("current")
    if not tname:
        raise HTTPException(status_code=400, detail="No table selected. Call POST /extract/select/{table} first.")

    meta = _get_table_meta(tname, db)
    plan = [
        {"column": col, "type": info["type"], "cleaning_step": info["step"]}
        for col, info in meta.items()
    ]
    return APIResponse(
        success=True,
        message=f"Cleaning plan for '{tname}' ({len(plan)} columns)",
        data={"table": tname, "plan": plan}
    )


@router.post("/run", response_model=APIResponse, summary="Run full ETL in 50 000-row chunks")
def run_etl(body: TransformRequest, db: Session = Depends(get_db)):
    """
    Launches a background ETL job on the selected table.
    
    - Automatically adds `cleaned_<col>` columns if they don't exist.
    - Processes rows in chunks of **50 000** to handle large tables.
    - Pass `steps` in the body to restrict which cleaning steps run (default: all).
    - Returns a `job_id` — poll `GET /transform/job/{job_id}` for progress.
    """
    tname = selected_table.get("current")
    if not tname:
        raise HTTPException(status_code=400, detail="No table selected.")

    meta    = _get_table_meta(tname, db)
    pk_col  = _get_pk(tname, db)

    # Filter steps if caller specified a subset
    if body.steps:
        invalid = [s for s in body.steps if s not in CLEANING_STEPS]
        if invalid:
            raise HTTPException(status_code=400, detail=f"Unknown steps: {invalid}")
        meta = {col: info for col, info in meta.items() if info["step"] in body.steps}

    if not meta:
        raise HTTPException(status_code=400, detail="No columns matched the requested steps.")

    # Ensure cleaned_* columns exist
    conn     = get_connection()
    pairs    = _ensure_cleaned_columns(tname, meta, conn)
    conn.close()

    # Create job record
    job_id = str(uuid.uuid4())[:8]
    jobs[job_id] = {
        "job_id":         job_id,
        "table_name":     tname,
        "status":         "pending",
        "total_rows":     0,
        "processed_rows": 0,
        "chunk_size":     CHUNK_SIZE,
        "chunks_done":    0,
        "chunks_total":   0,
        "error":          None,
    }

    # Launch background thread
    t = threading.Thread(target=_run_etl_job, args=(job_id, tname, pairs, pk_col), daemon=True)
    t.start()

    return APIResponse(
        success=True,
        message=f"ETL job started for table '{tname}'",
        data={"job_id": job_id, "poll_url": f"/transform/job/{job_id}"}
    )


@router.get("/job/{job_id}", response_model=APIResponse, summary="Poll ETL job progress")
def get_job(job_id: str):
    """Returns the current status and progress of an ETL job."""
    job = jobs.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail=f"Job '{job_id}' not found")

    pct = 0
    if job["total_rows"] > 0:
        pct = round((job["processed_rows"] / job["total_rows"]) * 100, 1)

    return APIResponse(
        success=True,
        message=f"Job {job_id} — {job['status']}",
        data={**job, "progress_pct": pct}
    )


@router.get("/jobs", response_model=APIResponse, summary="List all ETL jobs")
def list_jobs():
    """Returns all jobs ever launched in this server session."""
    return APIResponse(
        success=True,
        message=f"{len(jobs)} job(s) found",
        data=list(jobs.values())
    )


@router.post("/run-step/{step}", response_model=APIResponse, summary="Run a single named step")
def run_single_step(
    step: str,
    limit: int = Query(default=CHUNK_SIZE, ge=1),
    db:    Session = Depends(get_db)
):
    """
    Runs one specific cleaning step on the selected table (synchronously, up to `limit` rows).
    Useful for testing a single step before running the full job.
    """
    tname = selected_table.get("current")
    if not tname:
        raise HTTPException(status_code=400, detail="No table selected.")
    if step not in CLEANING_STEPS:
        raise HTTPException(status_code=404, detail=f"Unknown step '{step}'. Available: {list(CLEANING_STEPS.keys())}")

    meta   = _get_table_meta(tname, db)
    pk_col = _get_pk(tname, db)

    # Only columns that map to this step
    target_cols = {col: info for col, info in meta.items() if info["step"] == step}
    if not target_cols:
        raise HTTPException(status_code=400, detail=f"No columns in '{tname}' match step '{step}'")

    conn  = get_connection()
    pairs = _ensure_cleaned_columns(tname, target_cols, conn)

    cursor = conn.cursor()
    cols_select = ", ".join([f"`{pk_col}`"] + [f"`{r}`" for r, _, _ in pairs])
    cursor.execute(f"SELECT {cols_select} FROM `{tname}` LIMIT %s", (limit,))
    rows = cursor.fetchall()

    updated = 0
    for row in rows:
        pk_val   = row[0]
        raw_vals = row[1:]
        set_parts, values = [], []
        for i, (raw_col, cleaned_col, step_name) in enumerate(pairs):
            clean_fn  = CLEANING_STEPS[step_name]
            cleaned_v = clean_fn(raw_vals[i])
            set_parts.append(f"`{cleaned_col}` = %s")
            values.append(cleaned_v)
        values.append(pk_val)
        cursor.execute(
            f"UPDATE `{tname}` SET {', '.join(set_parts)} WHERE `{pk_col}` = %s",
            values
        )
        updated += 1

    conn.commit()
    cursor.close()
    conn.close()

    return APIResponse(
        success=True,
        message=f"Step '{step}' applied to {updated} rows in '{tname}'",
        data={"step": step, "rows_updated": updated, "columns_cleaned": [p[1] for p in pairs]}
    )


@router.get("/steps", response_model=APIResponse, summary="List all available cleaning steps")
def list_steps():
    """Returns all registered cleaning step names."""
    return APIResponse(
        success=True,
        message="Available cleaning steps",
        data=list(CLEANING_STEPS.keys())
    )
