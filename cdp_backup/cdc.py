"""Content-Defined Chunking using a Gear rolling hash (FastCDC-style).

Hash at byte i:  H(i) = sum_{j=0..31} GEAR[b[i-j]] << j   (mod 2^32)
which is exactly the rolling update  H = (H << 1) + GEAR[b]  over a 32-byte window.
A cut is declared when the top AVG_BITS bits of H are zero.  Because the hash
depends only on the last 32 bytes, boundaries follow the CONTENT, not the offset,
so inserting bytes only disturbs the chunk(s) near the edit (boundary-shift fix).

Computed with numpy (32 vectorised passes) so a 50 MB file chunks in seconds.
"""
import numpy as np
from config import MIN_CHUNK, AVG_BITS, MAX_CHUNK

_rng = np.random.RandomState(20260619)           # fixed seed => stable boundaries
GEAR = _rng.randint(0, 2 ** 32, size=256, dtype=np.uint64).astype(np.uint32)
MASK = np.uint32(((1 << AVG_BITS) - 1) << (32 - AVG_BITS))
WINDOW = 32
SEGMENT = 4 * 1024 * 1024


def _candidates(arr: np.ndarray) -> np.ndarray:
    """All (exclusive) cut positions where the gear hash matches the mask."""
    n = len(arr)
    parts = []
    for s in range(0, n, SEGMENT):
        e = min(n, s + SEGMENT)
        ws = max(0, s - (WINDOW - 1))             # overlap so hash is segment-independent
        g = GEAR[arr[ws:e]]
        h = g.copy()
        for j in range(1, WINDOW):
            if j < len(g):
                h[j:] += g[:-j] << np.uint32(j)
        h = h[s - ws:]
        parts.append(np.nonzero((h & MASK) == 0)[0] + s + 1)
    return np.concatenate(parts) if parts else np.empty(0, dtype=np.int64)


def chunk_boundaries(raw: bytes) -> list:
    arr = np.frombuffer(raw, dtype=np.uint8)
    n = len(arr)
    cands = _candidates(arr)
    cuts, pos = [], 0
    while pos < n:
        if n - pos <= MIN_CHUNK:
            cuts.append(n)
            break
        k = int(np.searchsorted(cands, pos + MIN_CHUNK))
        cut = int(cands[k]) if k < len(cands) else n
        if cut - pos > MAX_CHUNK:
            cut = pos + MAX_CHUNK
        cuts.append(cut)
        pos = cut
    return cuts


def chunk_data(raw: bytes):
    """Yield variable-length content-defined chunks of `raw`."""
    start = 0
    for cut in chunk_boundaries(raw):
        yield raw[start:cut]
        start = cut
