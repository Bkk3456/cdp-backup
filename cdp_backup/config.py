"""Central configuration for the CDP Backup Engine."""
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
WATCH_DIR = BASE_DIR / "watched"           # folder that is continuously protected
STORAGE_DIR = BASE_DIR / "storage"
HOT_DIR = STORAGE_DIR / "hot"              # fast local tier (raw chunks)
COLD_DIR = STORAGE_DIR / "cloud_cold"      # simulated cloud tier (zlib + AES-256-GCM)
RESTORE_DIR = BASE_DIR / "restored"
DB_PATH = STORAGE_DIR / "meta.db"
KEY_PATH = STORAGE_DIR / "secret.key"

# Content-defined chunking parameters (Gear rolling hash)
MIN_CHUNK = 2 * 1024          # never cut before 2 KB
AVG_BITS = 13                 # mask bits -> ~8 KB expected beyond MIN_CHUNK
MAX_CHUNK = 32 * 1024         # force a cut at 32 KB

DEBOUNCE_SECONDS = 0.5        # merge bursts of write events from editors
COLD_AFTER_SECONDS = 300      # chunk untouched for this long -> cold tier
TIER_INTERVAL = 15            # background tiering sweep every N seconds
PROMOTE_ON_RESTORE = False    # True = move cold chunks back to hot when restored (slower on Windows)

IGNORE_SUFFIXES = (".tmp", ".swp", ".swx", ".part", ".crdownload", "~")
IGNORE_PREFIXES = (".~", "~$", ".#")


def is_ignored(name: str) -> bool:
    return name.endswith(IGNORE_SUFFIXES) or name.startswith(IGNORE_PREFIXES) or name.startswith(".")


def ensure_dirs() -> None:
    for d in (WATCH_DIR, STORAGE_DIR, HOT_DIR, COLD_DIR, RESTORE_DIR):
        d.mkdir(parents=True, exist_ok=True)
