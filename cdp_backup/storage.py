"""Physical chunk store: HOT tier (raw) and COLD tier (zlib + AES-256-GCM)."""
import os
import zlib
from pathlib import Path
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
import config


def _atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


class ChunkStore:
    def __init__(self):
        config.ensure_dirs()
        if not config.KEY_PATH.exists():
            config.KEY_PATH.write_bytes(os.urandom(32))      # AES-256 key
            try:
                os.chmod(config.KEY_PATH, 0o600)
            except OSError:
                pass
        self.key = config.KEY_PATH.read_bytes()
        self.aes = AESGCM(self.key)

    def _ensure_key(self):
        if not config.KEY_PATH.exists():
            config.KEY_PATH.parent.mkdir(parents=True, exist_ok=True)
            config.KEY_PATH.write_bytes(self.key)

    def hot_path(self, h: str) -> Path:
        return config.HOT_DIR / h[:2] / h

    def cold_path(self, h: str) -> Path:
        return config.COLD_DIR / h[:2] / (h + ".enc")

    # ---- hot tier -------------------------------------------------------
    def write_hot(self, h: str, data: bytes) -> int:
        _atomic_write(self.hot_path(h), data)
        return len(data)

    # ---- cold tier ------------------------------------------------------
    def move_to_cold(self, h: str) -> int:
        """Compress + encrypt a hot chunk, replicate it to the cold dir, drop hot copy."""
        self._ensure_key()
        data = self.hot_path(h).read_bytes()
        nonce = os.urandom(12)
        blob = nonce + self.aes.encrypt(nonce, zlib.compress(data, 6), h.encode())
        _atomic_write(self.cold_path(h), blob)
        self.hot_path(h).unlink(missing_ok=True)
        return len(blob)

    def promote(self, h: str, data: bytes) -> int:
        """Rehydrate a cold chunk back into the hot tier."""
        self.write_hot(h, data)
        self.cold_path(h).unlink(missing_ok=True)
        return len(data)

    def read(self, h: str):
        """Return (raw_bytes, tier_it_was_found_in)."""
        try:
            return self.hot_path(h).read_bytes(), "hot"
        except FileNotFoundError:
            pass                                   # moved to cold meanwhile
        blob = self.cold_path(h).read_bytes()
        nonce, ct = blob[:12], blob[12:]
        return zlib.decompress(self.aes.decrypt(nonce, ct, h.encode())), "cold"

    def delete(self, h: str) -> None:
        self.hot_path(h).unlink(missing_ok=True)
        self.cold_path(h).unlink(missing_ok=True)
