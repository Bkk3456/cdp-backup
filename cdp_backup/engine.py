"""Core CDP engine: backup (chunk -> dedup -> store), restore (PITR), tiering, GC."""
import hashlib
import time
from collections import Counter
from pathlib import Path

import config
from config import COLD_AFTER_SECONDS
from db import connect, init_db
from cdc import chunk_data
from storage import ChunkStore


def fmt_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1024 or unit == "TB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.2f} {unit}"
        n /= 1024


class Engine:
    def __init__(self, watch_dir=None):
        config.ensure_dirs()
        init_db()
        self.watch_dir = Path(watch_dir or config.WATCH_DIR).resolve()
        self.store = ChunkStore()

    # ------------------------------------------------------------ helpers
    def rel(self, p) -> str:
        p = Path(p).resolve()
        try:
            return p.relative_to(self.watch_dir).as_posix()
        except ValueError:
            return p.name

    @staticmethod
    def _read(p: Path):
        for _ in range(5):                      # file may still be locked by editor
            try:
                return p.read_bytes()
            except FileNotFoundError:
                return None
            except OSError:
                time.sleep(0.2)
        return None

    @staticmethod
    def _journal(conn, event, path, detail, version_id=None, ms=None):
        conn.execute(
            "INSERT INTO journal(ts,event,path,version_id,detail,duration_ms) VALUES (?,?,?,?,?,?)",
            (time.time(), event, path, version_id, detail, ms),
        )

    # ------------------------------------------------------------ BACKUP
    def backup_file(self, path):
        """Watch -> Chunk -> Deduplicate -> Store. Returns stats dict or None if unchanged."""
        t0 = time.perf_counter()
        p = Path(path).resolve()
        if not p.is_file():
            return None
        raw = self._read(p)
        if raw is None:
            return None
        rel = self.rel(p)
        file_hash = hashlib.sha256(raw).hexdigest()

        conn = connect()
        try:
            last = conn.execute(
                "SELECT file_hash, deleted FROM versions WHERE path=? ORDER BY id DESC LIMIT 1", (rel,)
            ).fetchone()
            if last and not last["deleted"] and last["file_hash"] == file_hash:
                return None                      # identical content -> nothing to protect

            cap_ts = time.time()                 # capture time = point-in-time key

            # ---- heavy CPU + file I/O first, OUTSIDE any database write lock ----
            hashes, blobs = [], {}
            for data in chunk_data(raw):
                h = hashlib.sha256(data).hexdigest()
                hashes.append(h)
                blobs.setdefault(h, data)
            n_chunks = len(hashes)
            counts = Counter(hashes)
            uniq = list(blobs)
            existing = set()
            for i in range(0, len(uniq), 500):
                part = uniq[i:i + 500]
                q = ",".join("?" * len(part))
                existing.update(r["hash"] for r in conn.execute(
                    f"SELECT hash FROM chunks WHERE hash IN ({q})", part))
            new_hashes = [h for h in uniq if h not in existing]
            for h in new_hashes:
                self.store.write_hot(h, blobs[h])          # content-addressed => idempotent
            new_bytes = sum(len(blobs[h]) for h in new_hashes)
            new_chunks = len(new_hashes)
            dup_chunks = n_chunks - new_chunks

            # ---- one short transaction for all metadata ----
            now = time.time()
            ms = (time.perf_counter() - t0) * 1000
            with conn:
                vid = conn.execute(
                    "INSERT INTO versions(path,ts,size,file_hash,deleted,chunk_count,new_bytes) "
                    "VALUES (?,?,?,?,0,?,?)", (rel, cap_ts, len(raw), file_hash, n_chunks, new_bytes),
                ).lastrowid
                conn.executemany(
                    "INSERT OR IGNORE INTO chunks(hash,size,stored_size,ref_count,tier,created,last_access) "
                    "VALUES (?,?,?,0,'hot',?,?)",
                    [(h, len(blobs[h]), len(blobs[h]), now, now) for h in new_hashes])
                conn.executemany("UPDATE chunks SET ref_count=ref_count+?, last_access=? WHERE hash=?",
                                 [(c, now, h) for h, c in counts.items()])
                conn.executemany("INSERT INTO version_chunks(version_id,seq,chunk_hash) VALUES (?,?,?)",
                                 [(vid, i, h) for i, h in enumerate(hashes)])
                self._journal(
                    conn, "BACKUP", rel,
                    f"{n_chunks} chunks ({dup_chunks} dedup hits, {new_chunks} new), +{new_bytes} B physical",
                    vid, ms)
            return dict(version=vid, path=rel, size=len(raw), chunks=n_chunks, new_chunks=new_chunks,
                        dup_chunks=dup_chunks, new_bytes=new_bytes, seconds=ms / 1000)
        finally:
            conn.close()

    def record_delete(self, path):
        rel = self.rel(path)
        conn = connect()
        try:
            last = conn.execute(
                "SELECT deleted FROM versions WHERE path=? ORDER BY id DESC LIMIT 1", (rel,)
            ).fetchone()
            if not last or last["deleted"]:
                return None
            with conn:
                vid = conn.execute(
                    "INSERT INTO versions(path,ts,size,file_hash,deleted) VALUES (?,?,0,NULL,1)",
                    (rel, time.time()),
                ).lastrowid
                self._journal(conn, "DELETE", rel, "file deleted (history retained)", vid, 0)
            return dict(version=vid, path=rel)
        finally:
            conn.close()

    def backup_tree(self, root=None):
        """Initial scan: protect every existing file."""
        root = Path(root or self.watch_dir)
        files = [root] if root.is_file() else [f for f in root.rglob("*") if f.is_file()]
        out = []
        for f in files:
            if config.is_ignored(f.name):
                continue
            r = self.backup_file(f)
            if r:
                out.append(r)
        return out

    # ------------------------------------------------------------ RESTORE (PITR)
    def restore(self, rel_path, version_id=None, at=None, out=None):
        """Rebuild a file from its chunk recipe.
        version_id -> exact version; at (epoch secs) -> state at that moment; neither -> latest live version."""
        t0 = time.perf_counter()
        conn = connect()
        try:
            if version_id is not None:
                v = conn.execute("SELECT * FROM versions WHERE id=?", (version_id,)).fetchone()
            elif at is not None:
                v = conn.execute(
                    "SELECT * FROM versions WHERE path=? AND ts<=? ORDER BY id DESC LIMIT 1", (rel_path, at)
                ).fetchone()
            else:
                v = conn.execute(
                    "SELECT * FROM versions WHERE path=? AND deleted=0 ORDER BY id DESC LIMIT 1", (rel_path,)
                ).fetchone()
            if v is None:
                raise ValueError(f"No backup found for '{rel_path}' with that selector")
            if v["deleted"]:
                raise ValueError("File did not exist at that point in time (it was deleted)")

            hashes = [r["chunk_hash"] for r in conn.execute(
                "SELECT chunk_hash FROM version_chunks WHERE version_id=? ORDER BY seq", (v["id"],))]
            buf = bytearray()
            rehydrated = 0
            now = time.time()
            promoted = []
            for h in hashes:
                data, tier = self.store.read(h)
                if tier == "cold":
                    rehydrated += 1                      # chunk served from the encrypted cold tier
                    if config.PROMOTE_ON_RESTORE:        # optional hot-on-access promotion
                        self.store.promote(h, data)
                        promoted.append((len(data), h))
                buf += data
            with conn:                                   # one transaction for all metadata updates
                conn.executemany("UPDATE chunks SET tier='hot', stored_size=? WHERE hash=?", promoted)
                conn.executemany("UPDATE chunks SET last_access=? WHERE hash=?", [(now, h) for h in set(hashes)])

            ok = hashlib.sha256(buf).hexdigest() == v["file_hash"]
            if not ok:
                raise RuntimeError("Integrity check FAILED after reconstruction")
            target = Path(out) if out else self.watch_dir / v["path"]
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(bytes(buf))
            ms = (time.perf_counter() - t0) * 1000
            with conn:
                self._journal(conn, "RESTORE", v["path"],
                              f"version {v['id']} -> {target} ({len(hashes)} chunks, {rehydrated} read from cold tier)",
                              v["id"], ms)
            return dict(path=str(target), version=v["id"], size=len(buf), chunks=len(hashes),
                        rehydrated=rehydrated, verified=ok, seconds=ms / 1000, ts=v["ts"])
        finally:
            conn.close()

    # ------------------------------------------------------------ TIERING
    def tier_cold(self, age_seconds=None):
        age = COLD_AFTER_SECONDS if age_seconds is None else age_seconds
        cutoff = time.time() - age
        conn = connect()
        moved = raw_total = stored_total = 0
        try:
            rows = conn.execute(
                "SELECT hash,size FROM chunks WHERE tier='hot' AND last_access<=?", (cutoff,)).fetchall()
            updates = []
            for r in rows:
                try:
                    stored = self.store.move_to_cold(r["hash"])
                except (FileNotFoundError, PermissionError):
                    continue
                updates.append((stored, r["hash"]))
                moved += 1
                raw_total += r["size"]
                stored_total += stored
            with conn:
                conn.executemany("UPDATE chunks SET tier='cold', stored_size=? WHERE hash=?", updates)
            if moved:
                with conn:
                    self._journal(conn, "TIER", None,
                                  f"{moved} chunks -> cold (zlib+AES-256): {raw_total} B -> {stored_total} B", None, 0)
        finally:
            conn.close()
        return dict(moved=moved, raw_bytes=raw_total, stored_bytes=stored_total)

    # ------------------------------------------------------------ GC / PRUNE
    def prune(self, keep_last=5):
        """Drop old versions beyond keep_last per file; decrement refs; delete orphan chunks."""
        conn = connect()
        removed_versions = removed_chunks = freed = 0
        try:
            with conn:
                paths = [r["path"] for r in conn.execute("SELECT DISTINCT path FROM versions")]
                for p in paths:
                    old = conn.execute(
                        "SELECT id FROM versions WHERE path=? ORDER BY id DESC LIMIT -1 OFFSET ?", (p, keep_last)
                    ).fetchall()
                    for o in old:
                        vid = o["id"]
                        for r in conn.execute("SELECT chunk_hash FROM version_chunks WHERE version_id=?", (vid,)):
                            conn.execute("UPDATE chunks SET ref_count=ref_count-1 WHERE hash=?", (r["chunk_hash"],))
                        conn.execute("DELETE FROM version_chunks WHERE version_id=?", (vid,))
                        conn.execute("DELETE FROM versions WHERE id=?", (vid,))
                        removed_versions += 1
                for r in conn.execute("SELECT hash,stored_size FROM chunks WHERE ref_count<=0").fetchall():
                    self.store.delete(r["hash"])
                    conn.execute("DELETE FROM chunks WHERE hash=?", (r["hash"],))
                    removed_chunks += 1
                    freed += r["stored_size"]
                self._journal(conn, "PRUNE", None,
                              f"{removed_versions} versions, {removed_chunks} orphan chunks freed ({freed} B)", None, 0)
        finally:
            conn.close()
        return dict(versions=removed_versions, chunks=removed_chunks, freed=freed)

    # ------------------------------------------------------------ INTEGRITY
    def verify_integrity(self):
        """Re-read every chunk (decrypting cold ones) and compare against its SHA-256."""
        conn = connect()
        bad, total = [], 0
        try:
            for r in conn.execute("SELECT hash FROM chunks").fetchall():
                total += 1
                try:
                    data, _ = self.store.read(r["hash"])
                    if hashlib.sha256(data).hexdigest() != r["hash"]:
                        bad.append(r["hash"])
                except Exception:
                    bad.append(r["hash"])
        finally:
            conn.close()
        return dict(total=total, bad=bad)

    # ------------------------------------------------------------ QUERIES
    def list_files(self):
        conn = connect()
        try:
            rows = conn.execute(
                "SELECT path, COUNT(*) AS versions, MAX(ts) AS last_ts, "
                "(SELECT deleted FROM versions v2 WHERE v2.path=v.path ORDER BY id DESC LIMIT 1) AS deleted "
                "FROM versions v GROUP BY path ORDER BY path").fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def list_versions(self, path=None):
        conn = connect()
        try:
            if path:
                rows = conn.execute("SELECT * FROM versions WHERE path=? ORDER BY id DESC", (path,)).fetchall()
            else:
                rows = conn.execute("SELECT * FROM versions ORDER BY id DESC").fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def journal(self, limit=100):
        conn = connect()
        try:
            return [dict(r) for r in conn.execute("SELECT * FROM journal ORDER BY id DESC LIMIT ?", (limit,))]
        finally:
            conn.close()

    def stats(self):
        conn = connect()
        try:
            logical = conn.execute("SELECT COALESCE(SUM(size),0) FROM versions WHERE deleted=0").fetchone()[0]
            tiers = {r["tier"]: dict(r) for r in conn.execute(
                "SELECT tier, COUNT(*) AS n, COALESCE(SUM(size),0) AS raw, COALESCE(SUM(stored_size),0) AS stored "
                "FROM chunks GROUP BY tier")}
            hot = tiers.get("hot", dict(n=0, raw=0, stored=0))
            cold = tiers.get("cold", dict(n=0, raw=0, stored=0))
            physical = hot["stored"] + cold["stored"]
            raw_unique = hot["raw"] + cold["raw"]
            files = conn.execute("SELECT COUNT(DISTINCT path) FROM versions").fetchone()[0]
            versions = conn.execute("SELECT COUNT(*) FROM versions WHERE deleted=0").fetchone()[0]
            refs = conn.execute("SELECT COALESCE(SUM(ref_count),0) FROM chunks").fetchone()[0]
            return dict(
                files=files, versions=versions, logical=logical, physical=physical,
                dedup_ratio=(logical / physical) if physical else 0.0,
                raw_unique=raw_unique, dedup_only=(logical / raw_unique) if raw_unique else 0.0,
                compression=(raw_unique / physical) if physical else 0.0,
                saved_pct=(1 - physical / logical) * 100 if logical else 0.0,
                unique_chunks=hot["n"] + cold["n"], chunk_refs=refs,
                hot_chunks=hot["n"], hot_bytes=hot["stored"],
                cold_chunks=cold["n"], cold_raw=cold["raw"], cold_bytes=cold["stored"],
            )
        finally:
            conn.close()
