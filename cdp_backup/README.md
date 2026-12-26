# Multi-Tier Deduplicated CDP Backup Engine

Pipeline: Watch -> Chunk (Gear CDC) -> SHA-256 Dedup -> Store (hot) -> Tier (cold: zlib + AES-256-GCM) -> Restore (PITR)

## Files
| File | Role |
|---|---|
| config.py | paths + chunk-size + tiering settings |
| cdc.py | Content-Defined Chunking (Gear rolling hash, numpy-vectorised) |
| db.py | SQLite schema: chunks, versions, version_chunks (recipe), journal |
| storage.py | hot/cold chunk store, compression, AES-256-GCM encryption |
| engine.py | backup, restore (point-in-time), tiering, prune (GC), verify, stats |
| watcher.py | real-time watchdog hook, debounce, background tiering |
| cli.py | command line interface |
| dashboard.py | Streamlit UI |
| demo.py | automated end-to-end demo |

## Setup (once)
    python -m venv venv
    # Windows:  venv\Scripts\activate        Mac/Linux:  source venv/bin/activate
    pip install -r requirements.txt

## Quick self-test (start small!)
    python demo.py --size-mb 5
    python demo.py --size-mb 50      # after the 5 MB run works
    python cli.py reset --yes        # wipe data before the real demo

## Live demo (3 terminals, all inside this folder with venv active)
T1:  python cli.py watch
T2:  streamlit run dashboard.py      (tick "Auto-refresh")
T3:  (edit files in ./watched, run CLI commands)

## CLI cheat sheet
    python cli.py backup                       # one-off scan of ./watched
    python cli.py list                         # files
    python cli.py list demo.log                # versions of a file
    python cli.py restore demo.log             # latest
    python cli.py restore demo.log --version 1
    python cli.py restore demo.log --ago 120   # state 2 minutes ago
    python cli.py restore demo.log --at "2026-11-19 14:30:00"
    python cli.py restore demo.log --version 1 --out restored/old.log
    python cli.py tier --age 0                 # force cold tiering now
    python cli.py stats
    python cli.py verify
    python cli.py prune --keep 3
    python cli.py reset --yes
