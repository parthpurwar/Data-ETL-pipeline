"""
In-memory job store.
Tracks the ETL job state for the currently selected table.
In production you'd persist this to Redis or a jobs table.
"""
from typing import Dict, Any

# Holds the active ETL job: { job_id -> ETLJobStatus dict }
jobs: Dict[str, Dict[str, Any]] = {}

# Holds the currently selected table name for the session
selected_table: Dict[str, str] = {}   # key="current" -> table_name
