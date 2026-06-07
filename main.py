from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager

from database import ping
from routes import extract, transform, load


@asynccontextmanager
async def lifespan(app: FastAPI):
    ok = ping()
    print(f"{'✅' if ok else '❌'}  DB ping: {'connected' if ok else 'FAILED'}")
    yield


app = FastAPI(
    title="ETL Pipeline API",
    description="""
## ETL Pipeline — FastAPI + MySQL

### Typical workflow

| Step | Call | What happens |
|------|------|--------------|
| 1 | `GET /extract/tables` | See all tables + row counts |
| 2 | `POST /extract/select/{table}` | Pick the table to work on |
| 3 | `GET /extract/preview` | Spot-check raw rows |
| 4 | `GET /transform/plan` | See which cleaning step maps to each column |
| 5 | `POST /transform/run` | Launch chunked ETL job (50 000 rows/chunk) |
| 6 | `GET /transform/job/{job_id}` | Poll progress |
| 7 | `GET /load/verify` | Side-by-side raw vs cleaned |
| 8 | `GET /load/summary` | Fill-rate % per cleaned column |

Raw data is **never overwritten** — cleaned values go into new `cleaned_<col>` columns.
""",
    version="2.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(extract.router)
app.include_router(transform.router)
app.include_router(load.router)


@app.get("/", tags=["Health"])
def root():
    return {"status": "running", "docs": "/docs"}


@app.get("/health/db", tags=["Health"])
def health_db():
    ok = ping()
    return {
        "database": "connected" if ok else "unreachable",
        "host":     "103.171.180.169",
        "db":       "raw_clean_data",
    }
