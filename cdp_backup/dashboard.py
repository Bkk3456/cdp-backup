"""Streamlit dashboard:  streamlit run dashboard.py"""
import time
from datetime import datetime

import pandas as pd
import streamlit as st

import config
from engine import Engine, fmt_bytes

st.set_page_config(page_title="CDP Backup Engine", page_icon="🛡️", layout="wide")


@st.cache_resource
def get_engine():
    return Engine()


eng = get_engine()
ts = lambda t: datetime.fromtimestamp(t).strftime("%Y-%m-%d %H:%M:%S")

st.title("🛡️ Multi-Tier Deduplicated CDP Backup Engine")
auto = st.sidebar.checkbox("Auto-refresh every 3 s", value=False)
st.sidebar.caption(f"Watching: {config.WATCH_DIR}")
if st.sidebar.button("Refresh now"):
    st.rerun()

tab1, tab2, tab3, tab4, tab5 = st.tabs(["📊 Overview", "⏪ Versions & Restore", "🧊 Tiering", "📜 CDP Journal", "🔐 Integrity"])

with tab1:
    s = eng.stats()
    c = st.columns(5)
    c[0].metric("Protected files", s["files"])
    c[1].metric("Live versions", s["versions"])
    c[2].metric("Logical size (naive)", fmt_bytes(s["logical"]))
    c[3].metric("Physical on disk", fmt_bytes(s["physical"]))
    c[4].metric("Dedup ratio", f"{s['dedup_ratio']:.1f}x", f"{s['saved_pct']:.1f}% saved")
    left, right = st.columns(2)
    with left:
        st.subheader("Logical vs Physical")
        st.bar_chart(pd.DataFrame({"MB": [s["logical"] / 1e6, s["physical"] / 1e6]},
                                  index=["Naive full backups", "Deduplicated store"]))
    with right:
        st.subheader("Storage tiers (bytes on disk)")
        st.bar_chart(pd.DataFrame({"MB": [s["hot_bytes"] / 1e6, s["cold_bytes"] / 1e6]},
                                  index=["HOT (raw)", "COLD (zlib+AES-256)"]))
    st.caption(f"Dedup alone: {s['dedup_only']:.1f}x  |  zlib compression on cold tier: {s['compression']:.1f}x")
    st.caption(f"Unique chunks: {s['unique_chunks']}  |  chunk references: {s['chunk_refs']}  |  "
               f"hot {s['hot_chunks']} / cold {s['cold_chunks']}")
    vers = eng.list_versions()
    if vers:
        df = pd.DataFrame(vers)
        df["time"] = df["ts"].map(ts)
        df["new_physical"] = df["new_bytes"].map(fmt_bytes)
        df["logical"] = df["size"].map(fmt_bytes)
        st.subheader("Per-version write cost")
        st.dataframe(df[["id", "path", "time", "logical", "new_physical", "chunk_count", "deleted"]].head(30),
                     use_container_width=True, hide_index=True)

with tab2:
    files = eng.list_files()
    if not files:
        st.info("No backups yet. Run `python cli.py watch` and drop files into ./watched")
    else:
        sel = st.selectbox("File", [f["path"] + ("  [DELETED]" if f["deleted"] else "") for f in files])
        path = sel.replace("  [DELETED]", "")
        vers = [v for v in eng.list_versions(path)]
        st.dataframe(pd.DataFrame([{"version": v["id"], "time": ts(v["ts"]), "size": fmt_bytes(v["size"]),
                                    "new physical": fmt_bytes(v["new_bytes"]), "chunks": v["chunk_count"],
                                    "state": "DELETED" if v["deleted"] else "ok"} for v in vers]),
                     use_container_width=True, hide_index=True)
        mode = st.radio("Restore by", ["Version", "Timestamp (time-travel)"], horizontal=True)
        kw = {}
        if mode == "Version":
            live = [v for v in vers if not v["deleted"]]
            if live:
                kw["version_id"] = st.selectbox("Version", [v["id"] for v in live],
                                                format_func=lambda i: f"v{i}  ({ts(next(v['ts'] for v in live if v['id']==i))})")
        else:
            d = st.date_input("Date", datetime.now().date())
            t = st.time_input("Time", datetime.now().time().replace(microsecond=0))
            kw["at"] = datetime.combine(d, t).timestamp()
        dest = st.radio("Restore to", ["Original location (./watched)", "./restored folder"], horizontal=True)
        if st.button("⏪ Restore", type="primary"):
            try:
                out = (config.RESTORE_DIR / path) if dest.startswith("./restored") else None
                x = eng.restore(path, out=out, **kw)
                st.success(f"Restored v{x['version']} → {x['path']}  |  {fmt_bytes(x['size'])}, {x['chunks']} chunks, "
                           f"{x['rehydrated']} read from cold tier, SHA-256 verified ✔, {x['seconds']:.2f}s")
            except Exception as e:
                st.error(str(e))

with tab3:
    age = st.number_input("Move chunks idle for at least (seconds)", 0, 86400, config.COLD_AFTER_SECONDS)
    if st.button("🧊 Run tiering now"):
        x = eng.tier_cold(age)
        st.success(f"{x['moved']} chunks → cold: {fmt_bytes(x['raw_bytes'])} → {fmt_bytes(x['stored_bytes'])}")
    s = eng.stats()
    st.table(pd.DataFrame([
        {"Tier": "HOT (fast local, raw)", "Chunks": s["hot_chunks"], "Bytes on disk": fmt_bytes(s["hot_bytes"])},
        {"Tier": "COLD (simulated cloud, zlib + AES-256-GCM)", "Chunks": s["cold_chunks"],
         "Bytes on disk": fmt_bytes(s["cold_bytes"])}]))
    st.caption(f"Cold tier directory: {config.COLD_DIR}")

with tab4:
    j = eng.journal(200)
    if j:
        df = pd.DataFrame(j)
        df["time"] = df["ts"].map(ts)
        df["ms"] = df["duration_ms"].round(0)
        st.dataframe(df[["time", "event", "path", "version_id", "detail", "ms"]], use_container_width=True, hide_index=True)
    else:
        st.info("Journal is empty.")

with tab5:
    if st.button("🔐 Verify every chunk (SHA-256 + AES decrypt)"):
        x = eng.verify_integrity()
        (st.success if not x["bad"] else st.error)(f"Checked {x['total']} chunks — corrupted: {len(x['bad'])}")

if auto:
    time.sleep(3)
    st.rerun()
