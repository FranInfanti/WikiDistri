import os
import time
import heapq
import signal
import logging
import threading

from collections.abc import Callable
from common import entity, fault_tolerance, middleware, message_protocol, rabbitmq, storage, observability

# WATCHDOG ENVs
WATCHDOG_HOST = os.environ.get("WATCHDOG_HOST", "0.0.0.0")
WATCHDOG_BASE_PORT = int(os.environ.get("WATCHDOG_BASE_PORT", 5000))

# SUM_COUNT ENVs
ID = int(os.environ["ID"])
TOP_SIZE = int(os.environ.get("TOP_SIZE", 20))
CHUNK_SIZE = int(os.environ.get("CHUNK_SIZE", 1000))
COORDINATOR_ID = int(os.environ.get("COORDINATOR_ID", 0))

# RABBITMQ ENVs
MOM_HOST = os.environ.get("MOM_HOST", "rabbitmq")
SUM_COUNT_INSTANCES = int(os.environ.get("SUM_COUNT_INSTANCES", 1))
SUM_COUNT_PREFIX = os.environ.get("SUM_COUNT_PREFIX", "sum_count")
SUM_COUNT_PREFIX_QUEUE = os.environ.get("SUM_COUNT_PREFIX_QUEUE", "sum_count_queue")
GATEWAY_PREFIX = os.environ.get("GATEWAY_PREFIX", "gateway")
JOIN_TOP_INSTANCES = int(os.environ.get("JOIN_TOP_INSTANCES", 1))
JOIN_TOP_PREFIX_QUEUE = os.environ.get("JOIN_TOP_PREFIX_QUEUE", "join_top_queue")

#   STATE : the journal (small, ONE write per message)
#       "data:{req_id}:{message_id}" -> PENDING {"payload": entries, "seq": n} (journal entry, not yet in a snapshot)
#                                    -> COMPLETED {} (already folded into a snapshot)
#       "eof:{req_id}:{message_id}"  -> EOF_PENDING {"expected", "batch_id"} | EOF_COMPLETED {}
#   WORDS : the snapshot of each request (big, written once every SNAPSHOT_EVERY messages)
#       "words:{req_id}" -> {"stage": WORDS, "words": {word: [en, fr]}, "seq": n}
# `seq` is the per-request order in which messages were persisted. A snapshot with seq=n contains
# exactly the messages 1..n, so on restart the journal entries with seq > n are the ones to replay.
SNAPSHOT_EVERY = int(os.environ.get("SNAPSHOT_EVERY", 50))
SUM_COUNT_STATE_PATH = os.environ.get("SUM_COUNT_STATE_PATH", f"tmp/{SUM_COUNT_PREFIX}/{ID}/state.json")
SUM_COUNT_WORDS_PATH = os.environ.get("SUM_COUNT_WORDS_PATH", f"tmp/{SUM_COUNT_PREFIX}/{ID}/words.json")
COORDINATOR_STATE_PATH = os.environ.get("COORDINATOR_STATE_PATH", f"tmp/{SUM_COUNT_PREFIX}/{ID}/eof_state.json")

# STAGES
_PENDING_STAGE = "PENDING"
_COMPLETED_STAGE = "COMPLETED"
_EOF_PENDING_STAGE = "EOF_PENDING"
_EOF_COMPLETED_STAGE = "EOF_COMPLETED"
_WORDS_STAGE = "WORDS"

class SumCount:
    _TIMEOUT = 5.0
    _GATEWAY_QUEUE = f"{GATEWAY_PREFIX}_3"

    def __init__(self):
        signal.signal(signal.SIGTERM, self._sigterm_handler)

        self.is_running = True

        self._words_lock = threading.RLock()
        self.words: dict[int, dict[str, list[int]]] = {} # {req_id: {word: [en_count, fr_count]}}
        self._words_state = storage.AppendOnlyStore(SUM_COUNT_WORDS_PATH)

        self._seq: dict[int, int] = {} # The last seq persisted per request
        self._since: dict[int, int] = {} # messages applied since the last snapshot
        self._journal: dict[int, list[tuple[int, str]]] = {}

        self._trackers: dict[int, entity.MessageTracker] = {}
        self._trackers_lock = threading.RLock()

        self._state = storage.AppendOnlyStore(SUM_COUNT_STATE_PATH)
        self._pending_eof: dict[int, str] = {}

        self.input_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            host=MOM_HOST, queue_name=f"{SUM_COUNT_PREFIX_QUEUE}_{ID}"
        )

        self.join_top_queue_names = [f"{JOIN_TOP_PREFIX_QUEUE}_{i}" for i in range(JOIN_TOP_INSTANCES)]
        self.publisher = rabbitmq.RabbitPublisher(
            host=MOM_HOST,
            queues=[self._GATEWAY_QUEUE, *self.join_top_queue_names],
        )

        self.coordinator = rabbitmq.RabbitCoordinator(
            id=ID,
            host=MOM_HOST,
            prefix=SUM_COUNT_PREFIX,
            instances=SUM_COUNT_INSTANCES,
            on_all_recv=self._on_recv_all,
            on_commit=self._on_commit,
            get_tracker=self._get_tracker,
            state_path=COORDINATOR_STATE_PATH,
        )
        self.coordinator.start()

        self.watchdog = observability.Watchdog(
            host=WATCHDOG_HOST,
            port=WATCHDOG_BASE_PORT + ID,
            instances=[
                (f"{SUM_COUNT_PREFIX}_{i}", WATCHDOG_BASE_PORT + i)
                for i in range(SUM_COUNT_INSTANCES)
            ],
        )
        self.watchdog.start()

        self.__post_init__()

    def __post_init__(self):
        snap_seq: dict[int, int] = {}
        for key in self._words_state.pending(_WORDS_STAGE):
            req_id = int(key.split(":", 1)[1])
            rec = self._words_state.get(key)

            self.words[req_id] = rec["words"]
            self._seq[req_id] = snap_seq[req_id] = rec["seq"]
            self._get_tracker(req_id).record_recv(rec["seq"])

        journal = []
        for msg_key in self._state.pending(_PENDING_STAGE):
            try:
                _, req_id_str, message_id = msg_key.split(":", 2)
                req_id = int(req_id_str)
            except ValueError:
                logging.warning("Skipping malformed PENDING key: %s", msg_key)
                continue

            rec = self._state.get(msg_key)
            entries, seq = rec.get("payload"), rec.get("seq")
            if entries is None or seq is None:
                logging.error("Cannot replay message %s req_id=%s — payload missing", message_id, req_id)
                continue
            journal.append((req_id, seq, message_id, msg_key, entries))

        journal.sort(key=lambda j: (j[0], j[1]))

        folded = []
        for req_id, seq, message_id, msg_key, entries in journal:
            if seq <= snap_seq.get(req_id, 0):
                folded.append(msg_key)
                continue

            logging.info("Replaying PENDING message %s req_id=%s", message_id, req_id)
            self._seq[req_id] = max(self._seq.get(req_id, 0), seq)
            self._journal.setdefault(req_id, []).append((seq, msg_key))
            self._accumulate(req_id, message_id, entries, seq)

        self._state.put_many({k: {"stage": _COMPLETED_STAGE} for k in folded})

        for eof_key in self._state.pending(_EOF_PENDING_STAGE):
            try:
                _, req_id_str, _ = eof_key.split(":", 2)
                req_id = int(req_id_str)
            except ValueError:
                logging.warning("Skipping malformed EOF_PENDING key: %s", eof_key)
                continue

            rec = self._state.get(eof_key)
            logging.info("Replaying EOF_PENDING req_id=%s with expected_messages=%s", req_id, rec.get("expected", 0))
            self._pending_eof[req_id] = eof_key
            self.coordinator.on_eof(req_id=req_id, expected_messages=rec.get("expected", 0))


    def _new_tracker(self):
        return entity.message_tracker.MessageTracker()

    def _get_tracker(self, req_id: int):
        with self._trackers_lock:
            tracker = self._trackers.get(req_id)
            if tracker is None:
                tracker = self._trackers[req_id] = self._new_tracker()
            return tracker

    def _message_id(self, req_id: int, suffix: str) -> str:
        return f"{SUM_COUNT_PREFIX}_{ID}:{req_id}_{suffix}"


    def _sigterm_handler(self, _signum, _frame):
        logging.info("SIGTERM signal received, proceed to shutdown the service...")
        self.is_running = False
        try:
            self.input_queue.stop_consuming()
        except Exception:
            logging.warning("An error occurred while attempting to stop consumption from a queue")

    def _close(self):
        deadline = time.monotonic() + self._TIMEOUT
        logging.info(f"Waiting up to {self._TIMEOUT} seconds for active threads to stop")

        timed_out = []
        components = (
            ("coordinator", self.coordinator.stop),
            ("publisher", self.publisher.stop),
            ("watchdog", self.watchdog.stop)
        )
        for name, stop in components:
            if stop(timeout=max(0.0, deadline - time.monotonic())):
                timed_out.append(name)

        try:
            self.input_queue.close()
        except Exception:
            logging.warning("An error occurred while trying to close the input queue")

        if timed_out:
            logging.critical("Shutdown timed out with active components: %s", ", ".join(timed_out))
        else:
            logging.info("All resources have been released; goodbye")


    def _send_common_words(self, req_id: int, request_words: dict):
        chunk = []
        sent = index = 0

        # sorted: chunk `index` holds the same words after a replay
        for word, (en_count, fr_count) in sorted(request_words.items()):
            if en_count > 0 and fr_count > 0:
                chunk.append(word)

                if len(chunk) == CHUNK_SIZE:
                    self._send_chunk(req_id, index, chunk)
                    sent += len(chunk)
                    index += 1
                    chunk = []

        if chunk:
            self._send_chunk(req_id, index, chunk)
            sent += len(chunk)

        logging.info(f"{sent} common words were sent out of a total of {len(request_words)} words for req_id={req_id}")

    def _send_chunk(self, req_id: int, index: int, chunk: list[str]):
        logging.debug(f"Sending OPCODE_DATA message to {self._GATEWAY_QUEUE} for req_id={req_id}")

        self.publisher.publish_queue(
            queue=self._GATEWAY_QUEUE,
            message=message_protocol.internal.serialize(
                opcode=message_protocol.OPCODE_DATA,
                message_id=self._message_id(req_id, f"common_{index}"),
                req_id=req_id,
                batches=len(chunk),
                message=chunk,
            )
        )

    def _send_partial_top(self, req_id: int, request_words: dict):
        top = heapq.nsmallest(
            TOP_SIZE,
            ((-(en + fr), word) for word, (en, fr) in request_words.items()),
        )
        entries = [[word, -neg_total] for neg_total, word in top]

        top_process_queue_name = self.join_top_queue_names[req_id % JOIN_TOP_INSTANCES]
        logging.debug(f"Sending OPCODE_DATA message to {top_process_queue_name} for req_id={req_id}")

        self.publisher.publish_queue(
            queue=top_process_queue_name,
            message=message_protocol.internal.serialize(
                opcode=message_protocol.OPCODE_DATA,
                message_id=self._message_id(req_id, "top"),
                req_id=req_id,
                batches=len(entries),
                message=[ID, entries],
            ),
        )


    def _on_recv_all(self, req_id: int, _: list):
        logging.debug(f"Sending OPCODE_EOF message to {self._GATEWAY_QUEUE} for req_id={req_id}")

        eof_key = self._pending_eof[req_id]
        batch_id = self._state.get(eof_key)["batch_id"]

        self.publisher.publish_queue(
            queue=self._GATEWAY_QUEUE,
            message=message_protocol.internal.serialize(
                opcode=message_protocol.OPCODE_EOF,
                message_id=self._message_id(req_id, f"{batch_id}_eof"),
                req_id=req_id
            )
        )

        fault_tolerance.crash(at="BEFORE_EOF_COMPLETED")
        self._state.put(eof_key, {"stage": _EOF_COMPLETED_STAGE})
        fault_tolerance.crash(at="AFTER_EOF_COMPLETED")

        self._pending_eof.pop(req_id, None)

    def _on_commit(self, req_id: int):
        with self._words_lock:
            request_words = self.words.pop(req_id, {})
            self._seq.pop(req_id, None)
            self._since.pop(req_id, None)
            self._journal.pop(req_id, None)

        # send common words in English and French to the Gateway
        self._send_common_words(req_id, request_words)

        # send the partial top of words to the Top Process
        self._send_partial_top(req_id, request_words)
        fault_tolerance.crash(at="AFTER_COMMIT_SENT")

        # Everything was sent: the persisted state of the request is no longer needed.
        with self._words_lock:
            self._words_state.delete(f"words:{req_id}")

        self._state.delete_prefix(f"data:{req_id}:")
        with self._trackers_lock:
            self._trackers.pop(req_id, None)


    def _snapshot(self, req_id: int, seq: int):
        fault_tolerance.crash(at="BEFORE_SNAPSHOT")
        self._words_state.put(f"words:{req_id}", {
            "stage": _WORDS_STAGE,
            "words": {word: counts[:] for word, counts in self.words[req_id].items()},
            "seq": seq,
        })
        fault_tolerance.crash(at="AFTER_SNAPSHOT")

        entries = self._journal.get(req_id, [])
        # Only keep the batches that have not been saved
        self._journal[req_id] = [(s, k) for s, k in entries if s > seq]
        # All of the batches that have been saved are now in a _COMPLETED_STAGE
        self._state.put_many({k: {"stage": _COMPLETED_STAGE} for s, k in entries if s <= seq})
        # Resets the _since counter
        self._since[req_id] = 0

    def _accumulate(self, req_id, _, entries, seq):
        snap = None
        with self._words_lock:
            request_words = self.words.setdefault(req_id, {})
            for word, en_count, fr_count in entries:
                counts = request_words.setdefault(word, [0, 0])
                counts[0] += en_count
                counts[1] += fr_count

            self._since[req_id] = self._since.get(req_id, 0) + 1
            if self._since[req_id] >= SNAPSHOT_EVERY:
                # solo la copia y el bookkeeping bajo lock
                words_copy = {w: c[:] for w, c in request_words.items()}
                entries_j = self._journal.get(req_id, [])
                self._journal[req_id] = [(s, k) for s, k in entries_j if s > seq]
                self._since[req_id] = 0
                snap = (words_copy, [k for s, k in entries_j if s <= seq])

        if snap:
            fault_tolerance.crash(at="BEFORE_SNAPSHOT")
            self._words_state.put(f"words:{req_id}", {"stage": _WORDS_STAGE, "words": snap[0], "seq": seq})
            fault_tolerance.crash(at="AFTER_SNAPSHOT")
            self._state.put_many({k: {"stage": _COMPLETED_STAGE} for k in snap[1]})

        with self._trackers_lock:
            self._get_tracker(req_id).record_recv(1)

    def _handle_data(self, ack: Callable, *args):
        message_id, req_id, _, entries = args
        msg_key = f"data:{req_id}:{message_id}"
        logging.debug(f"Received OPCODE_DATA message for req_id={req_id}")

        stage = self._state.get(msg_key).get("stage")
        if stage is not None:
            logging.warning(f"Duplicate redelivery from broker for req_id={req_id}; acknowledge and discard")
            ack()
            return

        seq = self._seq.get(req_id, 0) + 1
        fault_tolerance.crash(at="BEFORE_SAVE_PENDING")
        self._state.put(msg_key, {"stage": _PENDING_STAGE, "payload": entries, "seq": seq})
        fault_tolerance.crash(at="AFTER_SAVE_PENDING")

        with self._words_lock:
            self._seq[req_id] = seq
            self._journal.setdefault(req_id, []).append((seq, msg_key))

        ack()
        fault_tolerance.crash(at="AFTER_DATA_ACK")

        self._accumulate(req_id, message_id, entries, seq)
        fault_tolerance.crash(at="AFTER_DATA_PROCESSED")

    def _handle_eof(self, ack: Callable, *args):
        message_id, req_id, _, expected_messages = args
        eof_key = f"eof:{req_id}:{message_id}"
        logging.debug(f"Received OPCODE_EOF message for req_id={req_id}")

        stage = self._state.get(eof_key).get("stage")
        if stage is not None:
            logging.warning(f"Duplicate redelivery from broker for req_id={req_id}; acknowledge and discard")
            ack()
            return

        fault_tolerance.crash(at="BEFORE_SAVE_EOF")
        self._state.put(eof_key, {
            "stage": _EOF_PENDING_STAGE,
            "expected": expected_messages,
            "batch_id": message_id,
        })
        fault_tolerance.crash(at="AFTER_SAVE_EOF")

        self._pending_eof[req_id] = eof_key

        ack()
        fault_tolerance.crash(at="AFTER_EOF_ACK")

        self.coordinator.on_eof(req_id=req_id, expected_messages=expected_messages)


    def _process_message(self, message, ack, nack):
        try:
            opcode, *args = message_protocol.internal.deserialize(message)

            if opcode == message_protocol.OPCODE_DATA:
                self._handle_data(ack, *args)
            elif opcode == message_protocol.OPCODE_EOF:
                self._handle_eof(ack, *args)
            else:
                logging.warning(f"Unexpected OPCODE received: {opcode}")
        except Exception:
            logging.exception("An error occured while processing a message")
            nack()

    def start(self):
        try:
            logging.info("Waiting to receive messages...")
            self.input_queue.start_consuming(self._process_message)
        except Exception:
            if self.is_running:
                logging.critical("An unexpected error occurred while running the service", exc_info=True)
                raise
            logging.debug("Interrupted by the SIGTERM signal")
        finally:
            self._close()

def main():
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s [%(levelname)s] %(threadName)s: %(message)s"
    )
    logging.getLogger("pika").propagate = False
    try:
        SumCount().start()
    except Exception:
        return 2
    return 0

if __name__ == "__main__":
    raise SystemExit(main())