"""Command line interface:  python cli.py <command>"""
import argparse
import shutil
import sys
import time
from datetime import datetime

import config
from engine import Engine, fmt_bytes


def ts_str(t): return datetime.fromtimestamp(t).strftime("%Y-%m-%d %H:%M:%S")


def main():
    ap = argparse.ArgumentParser(description="Multi-Tier Deduplicated CDP Backup Engine")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("watch", help="start real-time protection of ./watched")
    b = sub.add_parser("backup", help="one-off backup of a file or folder"); b.add_argument("path", nargs="?")
    l = sub.add_parser("list", help="list files / versions"); l.add_argument("path", nargs="?")
    r = sub.add_parser("restore", help="point-in-time restore"); r.add_argument("path")
    r.add_argument("--version", type=int); r.add_argument("--at", help='"YYYY-MM-DD HH:MM:SS" (local time)')
    r.add_argument("--ago", type=float, help="restore state as of N seconds ago"); r.add_argument("--out")
    t = sub.add_parser("tier", help="move idle chunks to cold tier now"); t.add_argument("--age", type=float, default=None)
    sub.add_parser("stats", help="dedup / tier statistics")
    sub.add_parser("verify", help="re-hash every chunk (decrypts cold tier)")
    p = sub.add_parser("prune", help="drop old versions + orphan chunks"); p.add_argument("--keep", type=int, default=5)
    z = sub.add_parser("reset", help="wipe all backup data"); z.add_argument("--yes", action="store_true")
    a = ap.parse_args()

    if a.cmd == "reset":
        if not a.yes:
            sys.exit("Add --yes to confirm wiping ./storage and ./restored")
        shutil.rmtree(config.STORAGE_DIR, ignore_errors=True)
        shutil.rmtree(config.RESTORE_DIR, ignore_errors=True)
        print("Backup data wiped."); return

    eng = Engine()
    if a.cmd == "watch":
        from watcher import run_watcher
        run_watcher(eng)
    elif a.cmd == "backup":
        res = eng.backup_tree(a.path) if a.path else eng.backup_tree()
        for x in res:
            print(f"{x['path']} v{x['version']}: {fmt_bytes(x['size'])} logical, {fmt_bytes(x['new_bytes'])} new physical, "
                  f"{x['chunks']} chunks ({x['dup_chunks']} dedup)")
        if not res: print("Nothing new to back up.")
    elif a.cmd == "list":
        if a.path:
            print(f"{'ID':>4}  {'TIME':19}  {'SIZE':>10}  {'NEW PHYS':>10}  CHUNKS  STATE")
            for v in eng.list_versions(a.path):
                print(f"{v['id']:>4}  {ts_str(v['ts'])}  {fmt_bytes(v['size']):>10}  {fmt_bytes(v['new_bytes']):>10}  "
                      f"{v['chunk_count']:>6}  {'DELETED' if v['deleted'] else 'ok'}")
        else:
            for f in eng.list_files():
                print(f"{f['path']:40} versions={f['versions']:<3} last={ts_str(f['last_ts'])} "
                      f"{'[DELETED]' if f['deleted'] else ''}")
    elif a.cmd == "restore":
        at = time.time() - a.ago if a.ago is not None else (
            datetime.strptime(a.at, "%Y-%m-%d %H:%M:%S").timestamp() if a.at else None)
        x = eng.restore(a.path, version_id=a.version, at=at, out=a.out)
        print(f"Restored v{x['version']} ({ts_str(x['ts'])}) -> {x['path']}\n"
              f"{fmt_bytes(x['size'])}, {x['chunks']} chunks, {x['rehydrated']} read from cold tier, "
              f"SHA-256 verified={x['verified']}, {x['seconds']:.2f}s")
    elif a.cmd == "tier":
        x = eng.tier_cold(a.age)
        print(f"Moved {x['moved']} chunks to cold: {fmt_bytes(x['raw_bytes'])} -> {fmt_bytes(x['stored_bytes'])}")
    elif a.cmd == "stats":
        s = eng.stats()
        print(f"Files: {s['files']}   Live versions: {s['versions']}")
        print(f"Logical (naive full backups): {fmt_bytes(s['logical'])}")
        print(f"Physical on disk            : {fmt_bytes(s['physical'])}")
        print(f"Dedup ratio                 : {s['dedup_ratio']:.1f}x   (saved {s['saved_pct']:.1f}%)")
        print(f"  of which dedup only       : {s['dedup_only']:.1f}x   (unique raw data {fmt_bytes(s['raw_unique'])}); compression adds {s['compression']:.1f}x")
        print(f"Unique chunks {s['unique_chunks']}  (refs {s['chunk_refs']})")
        print(f"HOT : {s['hot_chunks']} chunks, {fmt_bytes(s['hot_bytes'])}")
        print(f"COLD: {s['cold_chunks']} chunks, {fmt_bytes(s['cold_raw'])} raw -> {fmt_bytes(s['cold_bytes'])} stored")
    elif a.cmd == "verify":
        x = eng.verify_integrity()
        print(f"Checked {x['total']} chunks, corrupted: {len(x['bad'])}")
    elif a.cmd == "prune":
        x = eng.prune(a.keep)
        print(f"Removed {x['versions']} versions, {x['chunks']} orphan chunks, freed {fmt_bytes(x['freed'])}")


if __name__ == "__main__":
    main()
