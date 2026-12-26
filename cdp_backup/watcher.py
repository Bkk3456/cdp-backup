"""Real-time CDP file watcher (watchdog) with debouncing + background tiering."""
import threading
import time
from pathlib import Path

from watchdog.events import FileSystemEventHandler
from watchdog.observers import Observer

import config
from engine import Engine, fmt_bytes


class CDPHandler(FileSystemEventHandler):
    def __init__(self, engine: Engine):
        self.engine = engine
        self.pending = {}              # path -> (kind, last_event_time)
        self.lock = threading.Lock()

    def _queue(self, path, kind):
        if config.is_ignored(Path(path).name):
            return
        with self.lock:
            self.pending[str(path)] = (kind, time.time())

    def on_created(self, e):
        if not e.is_directory: self._queue(e.src_path, "write")

    def on_modified(self, e):
        if not e.is_directory: self._queue(e.src_path, "write")

    def on_deleted(self, e):
        if not e.is_directory: self._queue(e.src_path, "delete")

    def on_moved(self, e):
        if e.is_directory: return
        self._queue(e.src_path, "delete")
        self._queue(e.dest_path, "write")

    def drain(self):
        """Process events that have been quiet for DEBOUNCE_SECONDS."""
        now = time.time()
        with self.lock:
            due = [p for p, (_, t) in self.pending.items() if now - t >= config.DEBOUNCE_SECONDS]
            items = [(p, self.pending.pop(p)[0]) for p in due]
        for path, kind in items:
            try:
                self._handle(path, kind)
            except Exception as ex:          # keep protecting even if one event fails
                print(f"[ERROR  ] {path}: {ex}", flush=True)

    def _handle(self, path, kind):
        if True:
            if kind == "write" and Path(path).exists():
                r = self.engine.backup_file(path)
                if r:
                    print(f"[BACKUP ] {r['path']}  v{r['version']}  logical={fmt_bytes(r['size'])}  "
                          f"new_physical={fmt_bytes(r['new_bytes'])}  chunks={r['chunks']} "
                          f"(new {r['new_chunks']}, dedup {r['dup_chunks']})  {r['seconds']*1000:.0f} ms", flush=True)
            else:
                r = self.engine.record_delete(path)
                if r:
                    print(f"[DELETE ] {r['path']}  v{r['version']}  (history retained, restorable)", flush=True)


def _tier_loop(engine: Engine, stop: threading.Event):
    while not stop.wait(config.TIER_INTERVAL):
        try:
            r = engine.tier_cold()
        except Exception as ex:
            print(f"[ERROR  ] tiering: {ex}", flush=True); continue
        if r["moved"]:
            print(f"[TIER   ] {r['moved']} chunks -> cold tier  {fmt_bytes(r['raw_bytes'])} -> "
                  f"{fmt_bytes(r['stored_bytes'])} (zlib+AES-256)", flush=True)


def run_watcher(engine: Engine, initial_scan=True):
    if initial_scan:
        for r in engine.backup_tree():
            print(f"[SCAN   ] {r['path']}  v{r['version']}  new_physical={fmt_bytes(r['new_bytes'])}")
    handler = CDPHandler(engine)
    obs = Observer()
    obs.schedule(handler, str(engine.watch_dir), recursive=True)
    obs.start()
    stop = threading.Event()
    threading.Thread(target=_tier_loop, args=(engine, stop), daemon=True).start()
    print(f"Watching {engine.watch_dir}  (Ctrl+C to stop)  |  cold tier after {config.COLD_AFTER_SECONDS}s idle")
    try:
        while True:
            handler.drain()
            time.sleep(0.1)
    except KeyboardInterrupt:
        pass
    finally:
        stop.set(); obs.stop(); obs.join()
        print("\nWatcher stopped.")
