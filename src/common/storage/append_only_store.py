import os
import copy
import json
import tempfile
import threading

class AppendOnlyStore:
    """Drop-in replacement for AtomicStore backed by an append-only log.

    Each mutation appends ONE JSON line to the log (cost O(size of the record),
    not O(size of the whole store)):
        {"k": key, "v": record}   -> put
        {"d": key}                -> delete
        {"dp": prefix}            -> delete_prefix

    The full state lives in memory and is rebuilt by replaying the log on startup.
    A line is only valid once its trailing "\\n" is on disk, so a crash in the
    middle of an append leaves a torn tail that is discarded on load (the
    mutation simply never happened, same guarantee as the tmp+rename of AtomicStore).

    The log is compacted (rewritten with tmp + fsync + rename) only when it grows
    to COMPACT_RATIO times the live data, so the O(live) rewrite is amortized.
    """

    MIN_COMPACT_BYTES = 4 * 1024 * 1024
    COMPACT_RATIO = 2.0

    def __init__(self, path: str):
        self.path = path
        self._lock = threading.Lock()
        parent = os.path.dirname(path)
        if parent:
            os.makedirs(parent, exist_ok=True)

        self._data: dict[str, dict] = {}
        self._sizes: dict[str, int] = {}   # bytes of the line that holds each live key
        self._live = 0                     # sum of _sizes
        self._log_bytes = 0                # bytes currently in the log file

        self._load()
        self._f = open(path, "ab")

    def get(self, key) -> dict:
        with self._lock:
            return copy.deepcopy(self._data.get(str(key), {}))

    def put(self, key, record: dict, sync: bool = True):
        """
        Replace the entire record
        """
        key = str(key)
        with self._lock:
            size = self._append([{"k": key, "v": record}], sync)[0] # devuelve cuantos bytes ocupa esa linea
            self._set(key, record, size) # actualiza el estado en memoria
            self._maybe_compact()

    def put_many(self, records: dict, sync: bool = True):
        """Replace several records: one write and one fsync."""
        if not records:
            return

        with self._lock:
            ops = [{"k": str(k), "v": v} for k, v in records.items()]
            sizes = self._append(ops, sync)
            for op, size in zip(ops, sizes):
                self._set(op["k"], op["v"], size)
            self._maybe_compact()

    def update(self, key, **fields):
        key = str(key)
        with self._lock:
            record = {**self._data.get(key, {}), **fields}
            size = self._append([{"k": key, "v": record}], True)[0]
            self._set(key, record, size)
            self._maybe_compact()

    def pending(self, stage: str) -> list[str]:
        with self._lock:
            return [k for k, v in self._data.items() if v.get("stage") == stage]

    def delete(self, key, sync: bool = True):
        key = str(key)
        with self._lock:
            if key not in self._data:
                return
            self._append([{"d": key}], sync)
            self._drop(key)

    def delete_prefix(self, prefix: str, sync: bool = True):
        """Remove every key that starts with `prefix` with a single log line."""
        with self._lock:
            if not any(k.startswith(prefix) for k in self._data):
                return
            self._append([{"dp": prefix}], sync)
            for k in [k for k in self._data if k.startswith(prefix)]:
                self._drop(k)

    def sync(self):
        """Make every sync=False mutation durable."""
        with self._lock:
            self._f.flush()
            os.fsync(self._f.fileno())

    def close(self):
        with self._lock:
            self._f.close()

    def _append(self, ops: list[dict], sync: bool):
        # transforma las operaciones a lineas JSON
        lines = [
            (json.dumps(op, separators=(",", ":")) + "\n").encode()
            for op in ops
        ]

        # escribe las lineas
        self._f.write(b"".join(lines))
        self._f.flush()
        
        if sync:
            os.fsync(self._f.fileno())
        
        sizes = [len(line) for line in lines]
        self._log_bytes += sum(sizes)
        
        return sizes

    def _set(self, key: str, record: dict, size: int):
        self._live -= self._sizes.get(key, 0)
        self._data[key] = record
        self._sizes[key] = size
        self._live += size

    def _drop(self, key: str):
        self._data.pop(key, None)
        self._live -= self._sizes.pop(key, 0)

    def _load(self):
        try:
            with open(self.path, "rb") as f:
                raw = f.read()
        except FileNotFoundError:
            return

        if b"\n" not in raw:
            try:
                legacy = json.loads(raw)
            except (json.JSONDecodeError, UnicodeDecodeError):
                legacy = None

            if isinstance(legacy, dict) and not any(op in legacy for op in ("k", "d", "dp")):
                if all(isinstance(record, dict) for record in legacy.values()):
                    self._migrate_legacy_atomic(legacy)
                    raw = b"".join(
                        (json.dumps({"k": str(key), "v": record}, separators=(",", ":")) + "\n").encode()
                        for key, record in legacy.items()
                    )

        pos = 0
        while True:
            nl = raw.find(b"\n", pos)
            if nl == -1:
                break
            try:
                op = json.loads(raw[pos:nl])
            except ValueError:
                # A complete line that does not parse is real corruption, not a torn tail
                raise ValueError(f"Corrupt record at byte {pos} of {self.path}")
            if "dp" in op:
                for k in [k for k in self._data if k.startswith(op["dp"])]:
                    self._drop(k)
            elif "d" in op:
                self._drop(op["d"])
            else:
                self._set(op["k"], op["v"], nl + 1 - pos)
            pos = nl + 1

        if pos < len(raw):  # torn tail from a crash mid-append: discard it
            with open(self.path, "r+b") as f:
                f.truncate(pos)
                f.flush()
                os.fsync(f.fileno())
        self._log_bytes = pos

    def _migrate_legacy_atomic(self, legacy: dict):
        directory = os.path.dirname(self.path) or "."
        fd, tmp = tempfile.mkstemp(dir=directory)
        with os.fdopen(fd, "wb") as f:
            for key, record in legacy.items():
                f.write((json.dumps({"k": str(key), "v": record}, separators=(",", ":")) + "\n").encode())
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)

    def _maybe_compact(self):
        if self._log_bytes > max(
            self.MIN_COMPACT_BYTES,
            self.COMPACT_RATIO * self._live
        ):
            self._compact()

    def _compact(self):
        directory = os.path.dirname(self.path) or "."
        fd, tmp = tempfile.mkstemp(dir=directory)
        with os.fdopen(fd, "wb") as f:
            for key, record in self._data.items():
                f.write((json.dumps({"k": key, "v": record}, separators=(",", ":")) + "\n").encode())
            f.flush()
            os.fsync(f.fileno())

        self._f.close()
        os.replace(tmp, self.path)
        dir_fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)

        self._f = open(self.path, "ab")
        self._log_bytes = os.path.getsize(self.path)

    def keys(self) -> list[str]:
        with self._lock:
            return list(self._data.keys())