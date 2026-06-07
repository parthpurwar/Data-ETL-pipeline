from pydantic import BaseModel
from typing import Optional, List, Any, Dict


class APIResponse(BaseModel):
    success: bool
    message: str
    data:    Optional[Any] = None


class TableInfo(BaseModel):
    table_name:  str
    row_count:   int
    columns:     List[Dict[str, str]]   # [{name, type, nullable, key}]


class ETLJobStatus(BaseModel):
    job_id:          str
    table_name:      str
    status:          str                # pending | running | done | failed
    total_rows:      int
    processed_rows:  int
    chunk_size:      int
    chunks_done:     int
    chunks_total:    int
    error:           Optional[str] = None


class TransformRequest(BaseModel):
    steps: Optional[List[str]] = None  # None = run all available steps
