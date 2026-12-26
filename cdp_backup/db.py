"""SQLite metadata registry: chunk index, file versions (recipes), CDP journal."""
import sqlite3
import config

SCHEMA = """
CREATE TABLE IF NOT EXISTS chunks (
    hash        TEXT PRIMARY KEY,          -- SHA-256 of raw chunk
    size        INTEGER NOT NULL,          -- raw size
    stored_size INTEGER NOT NULL,          -- bytes on disk (compressed+encrypted if cold)
    ref_count   INTEGER NOT NULL DEFAULT 1,
    tier        TEXT NOT NULL DEFAULT 'hot',
    created     REAL NOT NULL,
    last_access REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS versions (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    path        TEXT NOT NULL,
    ts          REAL NOT NULL,             -- CDP timestamp (point-in-time key)
    size        INTEGER NOT NULL,
    file_hash   TEXT,
    deleted     INTEGER NOT NULL DEFAULT 0,
    chunk_count INTEGER NOT NULL DEFAULT 0,
    new_bytes   INTEGER NOT NULL DEFAULT 0 -- physical bytes newly written for this version
);
CREATE TABLE IF NOT EXISTS version_chunks (  -- the file "recipe"
    version_id  INTEGER NOT NULL,
    seq         INTEGER NOT NULL,
    chunk_hash  TEXT NOT NULL,
    PRIMARY KEY (version_id, seq)
);
CREATE TABLE IF NOT EXISTS journal (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    ts          REAL NOT NULL,
    event       TEXT NOT NULL,
    path        TEXT,
    version_id  INTEGER,
    detail      TEXT,
    duration_ms REAL
);
CREATE INDEX IF NOT EXISTS idx_versions_path_ts ON versions(path, ts);
CREATE INDEX IF NOT EXISTS idx_chunks_tier ON chunks(tier, last_access);
"""


def connect() -> sqlite3.Connection:
    config.STORAGE_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(config.DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.executescript(SCHEMA)          # self-heal if the DB was wiped while running
    return conn


def init_db() -> None:
    conn = connect()
    with conn:
        conn.executescript(SCHEMA)
    conn.close()
