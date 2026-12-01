import os
import logging
import threading

from common import storage

class PerRequestAppendOnlyStore:
    """Routes JoinAverage records to one AppendOnlyStore per req_id."""

    def __init__(self, legacy_path: str, request_dir: str):
        self.request_dir = request_dir
        os.makedirs(request_dir, exist_ok=True)
        self._stores: dict[int, storage.AppendOnlyStore] = {}
        self._lock = threading.RLock()
        self._migrate_legacy(legacy_path)
        self._load_existing()

    @staticmethod
    def _req_id_from_key(key: str):
        parts = str(key).split(":", 2)
        if len(parts) < 2:
            return None
        try:
            return int(parts[1])
        except (TypeError, ValueError):
            return None

    def _get_store(self, req_id: int) -> storage.AppendOnlyStore:
        req_id = int(req_id)
        with self._lock:
            store = self._stores.get(req_id)
            if store is None:
                path = os.path.join(self.request_dir, f"{req_id}.log")
                store = storage.AppendOnlyStore(path)
                self._stores[req_id] = store
            return store

    def _migrate_legacy(self, legacy_path: str):
        if not os.path.isfile(legacy_path):
            return

        legacy = storage.AppendOnlyStore(legacy_path)
        try:
            for key in legacy.keys():
                req_id = self._req_id_from_key(key)
                if req_id is None:
                    logging.warning("Skipping legacy JoinAverage key without req_id: %s", key)
                    continue
                self._get_store(req_id).put(key, legacy.get(key))
        finally:
            legacy.close()

        try:
            os.remove(legacy_path)
        except FileNotFoundError:
            pass
        except OSError:
            logging.warning("Could not remove migrated JoinAverage legacy state", exc_info=True)

    def _load_existing(self):
        for name in os.listdir(self.request_dir):
            if not name.endswith(".log"):
                continue
            req_id_text = name[:-4]
            try:
                req_id = int(req_id_text)
            except ValueError:
                continue
            self._get_store(req_id)

    def get(self, key: str) -> dict:
        req_id = self._req_id_from_key(key)
        if req_id is None:
            return {}
        return self._get_store(req_id).get(key)

    def put(self, key: str, record: dict):
        req_id = self._req_id_from_key(key)
        if req_id is None:
            raise ValueError(f"JoinAverage state key has no req_id: {key}")
        self._get_store(req_id).put(key, record)

    def put_many(self, records: dict):
        grouped: dict[int, dict] = {}
        for key, record in records.items():
            req_id = self._req_id_from_key(key)
            if req_id is None:
                raise ValueError(f"JoinAverage state key has no req_id: {key}")
            grouped.setdefault(req_id, {})[key] = record

        for req_id, grouped_records in grouped.items():
            self._get_store(req_id).put_many(grouped_records)

    def update(self, key: str, **fields):
        req_id = self._req_id_from_key(key)
        if req_id is None:
            raise ValueError(f"JoinAverage state key has no req_id: {key}")
        self._get_store(req_id).update(key, **fields)

    def pending(self, stage: str) -> list[str]:
        keys = []
        with self._lock:
            for store in self._stores.values():
                keys.extend(store.pending(stage))
        return keys

    def delete(self, key: str):
        req_id = self._req_id_from_key(key)
        if req_id is not None:
            self._get_store(req_id).delete(key)

    def delete_prefix(self, prefix: str):
        parts = str(prefix).split(":", 2)
        try:
            req_id = int(parts[1])
        except (IndexError, TypeError, ValueError):
            return
        self._get_store(req_id).delete_prefix(prefix)

    def close(self):
        with self._lock:
            stores = list(self._stores.values())
        for store in stores:
            try:
                store.close()
            except Exception:
                logging.warning("Error closing per-request JoinAverage state store", exc_info=True)
