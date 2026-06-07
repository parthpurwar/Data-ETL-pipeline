import pymysql
import pymysql.cursors
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker, DeclarativeBase
from urllib.parse import quote_plus

DB_CONFIG = {
    "host":            "103.171.180.169",
    "user":            "intern_iit",
    "password":        "intern@iit",
    "database":        "raw_clean_data",
    "charset":         "utf8mb4",
    "connect_timeout": 30,       # seconds to wait when opening a connection
    "read_timeout":    60,       # seconds to wait for a query response
    "write_timeout":   60,
}
encoded_password = quote_plus(DB_CONFIG["password"])

DATABASE_URL = (
    f"mysql+pymysql://{DB_CONFIG['user']}:{encoded_password}"
    f"@{DB_CONFIG['host']}/{DB_CONFIG['database']}?charset={DB_CONFIG['charset']}"
    f"&connect_timeout=30"
)

engine = create_engine(
    DATABASE_URL,
    echo=False,
    pool_pre_ping=True,        # test connection before use
    pool_recycle=1800,         # recycle connections every 30 min
    pool_timeout=30,           # wait up to 30s for a pool slot
    connect_args={
        "connect_timeout": 30,
        "read_timeout":    60,
        "write_timeout":   60,
    }
)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


class Base(DeclarativeBase):
    pass


def get_db():
    """FastAPI dependency — yields a SQLAlchemy session."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def get_connection(retries: int = 3, delay: float = 2.0):
    """
    Raw pymysql connection with retry logic.
    Retries up to `retries` times with `delay` seconds between attempts.
    """
    import time
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            conn = pymysql.connect(**DB_CONFIG)
            return conn
        except Exception as e:
            last_err = e
            print(f"⚠️  DB connect attempt {attempt}/{retries} failed: {e}")
            if attempt < retries:
                time.sleep(delay)
    print(f"❌ All {retries} DB connection attempts failed.")
    return None


def ping() -> bool:
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return True
    except Exception:
        return False
