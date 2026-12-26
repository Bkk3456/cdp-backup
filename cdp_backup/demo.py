"""Automated end-to-end demo / self-test:  python demo.py [--size-mb 50]"""
import argparse
import hashlib
import random
import shutil
import time

import config
from engine import Engine, fmt_bytes


def make_log(path, size_mb):
    rnd = random.Random(42)
    lv = ["INFO", "INFO", "INFO", "WARN", "ERROR", "DEBUG"]
    msgs = ["payment accepted", "cache miss", "user login", "disk usage high", "retry scheduled", "order shipped"]
    target, written = size_mb * 1024 * 1024, 0
    with open(path, "w") as f:
        while written < target:
            block = "".join(
                f"2026-11-19 {rnd.randint(0,23):02d}:{rnd.randint(0,59):02d}:{rnd.randint(0,59):02d} {rnd.choice(lv)} "
                f"svc-{rnd.randint(1,40)} req={rnd.getrandbits(48):012x} ip=10.{rnd.randint(0,255)}.{rnd.randint(0,255)}."
                f"{rnd.randint(1,254)} latency={rnd.randint(1,900)}ms msg=\"{rnd.choice(msgs)}\"\n" for _ in range(2000))
            f.write(block); written += len(block)


def sha(p): return hashlib.sha256(open(p, "rb").read()).hexdigest()


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--size-mb", type=int, default=50)
    ap.add_argument("--no-reset", action="store_true")
    a = ap.parse_args()
    if not a.no_reset:
        print("(wiping old backup data first; do not run this while the watcher is running)")
        shutil.rmtree(config.STORAGE_DIR, ignore_errors=True); shutil.rmtree(config.RESTORE_DIR, ignore_errors=True)
        (config.WATCH_DIR / "demo.log").unlink(missing_ok=True)
    eng = Engine()
    f = config.WATCH_DIR / "demo.log"

    print(f"1) Generating {a.size_mb} MB log file ...")
    make_log(f, a.size_mb)
    h0 = sha(f)
    r = eng.backup_file(f); v1 = r["version"]
    print(f"   Full backup : logical {fmt_bytes(r['size'])}, physical {fmt_bytes(r['new_bytes'])}, "
          f"{r['chunks']} chunks in {r['seconds']:.1f}s")

    print("2) Inserting ONE paragraph at the very START of the file (worst case for fixed-size chunking) ...")
    para = ("\n[INCIDENT NOTE] Ops team added this paragraph at 14:05 to document the failover event "
            "and the follow-up actions agreed during the review call.\n\n").encode()
    raw = f.read_bytes(); f.write_bytes(para + raw)
    r = eng.backup_file(f)
    print(f"   Version 2   : logical {fmt_bytes(r['size'])}, NEW physical only {fmt_bytes(r['new_bytes'])} "
          f"({r['new_chunks']} new chunks, {r['dup_chunks']} dedup hits) in {r['seconds']:.1f}s")

    print("3) Simulating ransomware / accidental delete ...")
    f.unlink(); eng.record_delete(f)
    print("   File deleted from disk:", not f.exists())

    print("4) Point-in-time restore of version 1 (before the edit) ...")
    x = eng.restore("demo.log", version_id=v1)
    print(f"   Restored in {x['seconds']:.2f}s, SHA-256 matches original: {sha(f) == h0}")

    print("5) Tiering: push all chunks to the encrypted cold tier, then restore from cold ...")
    t = eng.tier_cold(0)
    print(f"   Cold tier: {t['moved']} chunks {fmt_bytes(t['raw_bytes'])} -> {fmt_bytes(t['stored_bytes'])} (zlib + AES-256-GCM)")
    f.unlink()
    x = eng.restore("demo.log")
    print(f"   Restored latest from cold in {x['seconds']:.2f}s, read {x['rehydrated']} chunks from cold, verified={x['verified']}")

    s = eng.stats()
    print("\n=== SUMMARY ===")
    print(f"Logical (2 naive full backups): {fmt_bytes(s['logical'])}")
    print(f"Physical actually stored      : {fmt_bytes(s['physical'])}   -> dedup ratio {s['dedup_ratio']:.1f}x")
    v = eng.verify_integrity()
    print(f"Integrity: {v['total']} chunks re-hashed, {len(v['bad'])} corrupted")


if __name__ == "__main__":
    main()
