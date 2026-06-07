# ETL Pipeline API v2 — FastAPI + MySQL

Dynamic ETL pipeline: pick any table, auto-detect columns, clean in 50 000-row chunks.

---

## Setup

```bash
pip install -r requirements.txt
uvicorn main:app --reload
# Swagger UI → http://localhost:8000/docs
```

---

## Full Workflow

### 1. See all tables
```
GET /extract/tables
```
Returns every table with row count + column schema.

### 2. Select a table
```
POST /extract/select/{table}
```
All subsequent calls operate on this table.

### 3. Preview raw data
```
GET /extract/preview?n=20
```

### 4. See the cleaning plan
```
GET /transform/plan
```
Shows which cleaning step will be applied to each column (auto-detected).

### 5. Launch the ETL job
```
POST /transform/run
Body: {}                          # run all steps
Body: {"steps": ["email","name"]} # or specific steps only
```
Returns a `job_id`. Rows are processed in **chunks of 50 000**.
Cleaned values are written to new `cleaned_<col>` columns (raw data untouched).

### 6. Poll progress
```
GET /transform/job/{job_id}
```
```json
{
  "status": "running",
  "total_rows": 1200000,
  "processed_rows": 350000,
  "progress_pct": 29.2,
  "chunks_done": 7,
  "chunks_total": 24
}
```

### 7. Verify results
```
GET /load/verify?n=20      ← side-by-side raw vs cleaned
GET /load/summary          ← fill-rate % per cleaned column
GET /load/cleaned          ← paginated cleaned rows
```

---

## Single-step testing
```
POST /transform/run-step/email?limit=1000
```
Runs only the email cleaning step on the first 1 000 rows — good for QA before a full run.

---

## How cleaned columns are added

The pipeline auto-detects columns and auto-adds `cleaned_*` columns:

| Raw column | Detected step | Added column |
|---|---|---|
| `customer_name` | `name` | `cleaned_customer_name` |
| `email_address` | `email` | `cleaned_email_address` |
| `mobile_no` | `phone` | `cleaned_mobile_no` |
| `annual_salary` | `salary` | `cleaned_annual_salary` |
| `dob` | `date` | `cleaned_dob` |

---

## Adding a new cleaning step

1. Write the function in `cleaning/clean_basic.py`
2. Register it in `CLEANING_STEPS`
3. Add a keyword match in `infer_step_for_column` if needed

No route changes required.
