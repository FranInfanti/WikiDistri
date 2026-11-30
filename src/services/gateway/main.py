import io
import os
import csv
import json
import time
import signal
import socket
import client
import logging
import functools
import threading
import itertools

from common import middleware, message_protocol, rabbitmq

HOST = os.environ["HOST"]
PORT = int(os.environ["PORT"])
JOBS = int(os.environ["JOBS"])
BATCH_SIZE = int(os.environ["BATCH_SIZE"])
MOM_HOST = os.environ.get("MOM_HOST", "rabbitmq")
GATEWAY_PREFIX = os.environ.get("GATEWAY_PREFIX", "gateway")
FILTER_QUEUE = os.environ.get("FILTER_QUEUE", "filter_queue")
FILTER_INSTANCES = int(os.environ["FILTER_INSTANCES"])
WORD_READER_QUEUE = os.environ.get("WORD_READER_QUEUE", "word_reader_queue")
WORD_READER_INSTANCES = int(os.environ["WORD_READER_INSTANCES"])

SHARDS = {FILTER_QUEUE: FILTER_INSTANCES, WORD_READER_QUEUE: WORD_READER_INSTANCES}

ENVELOPE_OVERHEAD = 64 # bytes reserved for [opcode, req_id, batches, [ ... ]]

def job_format(job_id: int, messages: list):
    batch = []
    for message in messages:
        if job_id == 1:
            logging.debug(f"Formatting message for job_id={job_id}: {message}")
            # [..., [ [url_0, date_modified_0], ..., [url_n, date_modified_n] ]]
            url, date_modified = message
            batch.append(
                f"{job_id},{url},{date_modified}"
            )
        elif job_id == 2:
            logging.debug(f"Formatting message for job_id={job_id}: {message}")
            # [..., [name, article_url, image_url, image_content_type, image_bytes]]
            name, url, image_url, image_content_type, b64_image_bytes = message
            row = io.StringIO(newline="")
            csv.writer(row, lineterminator="\n").writerow(
                [job_id, name, url, image_url or "", image_content_type or "", b64_image_bytes or ""]
            )
            batch.append(row.getvalue()[:-1])
        elif job_id == 3:
            logging.debug(f"Formatting message for job_id={job_id}: {message}")
            # [..., [ word_0, ..., word_n ]]
            word = message
            batch.append(
                f"{job_id},{word}"
            )
        elif job_id == 4:
            logging.debug(f"Formatting message for job_id={job_id}: {message}")
            # [..., [ [word_0, count_0], ..., [word_n, count_n] ]]
            word, count = message
            batch.append(f"{job_id},{word},{count}")
        elif job_id == 5:
            logging.debug(f"Formatting message for job_id={job_id}: {message}")
            # [..., [ [url_0, amount_0], ..., [url_n, amount_n] ]]
            url, amount = message
            batch.append(
                f"{job_id},{url},{amount}"
            )
        else:
            raise ValueError(f"Unknown job id: {job_id}")
    
    return message_protocol.batching.batch_messages(batch)

class Gateway:
    _TIMEOUT = 10.0
    _HANDLE_CLIENT_REQUEST_PREFIX = "Uploader"
    _HANDLE_CLIENT_RESPONSE_PREFIX = "Consumer"

    def __init__(self, host: str, port: int):
        signal.signal(signal.SIGTERM, self._sigterm_handler)

        self.filter_queue_names = [f"{FILTER_QUEUE}_{i}" for i in range(FILTER_INSTANCES)]
        self.word_reader_queue_names = [f"{WORD_READER_QUEUE}_{i}" for i in range(WORD_READER_INSTANCES)]

        self.publisher = rabbitmq.RabbitPublisher(
            host=MOM_HOST,
            queues=[*self.filter_queue_names, *self.word_reader_queue_names],
        )

        self.input_queues = {
            job_id: middleware.MessageMiddlewareQueueRabbitMQ(
                host=MOM_HOST,
                queue_name=f"{GATEWAY_PREFIX}_{job_id}"
            )
            for job_id in range(1, JOBS + 1)
        }

        self.is_running = True
        self.server_socket = None
        self.server_host = host
        self.server_port = port
        self.req_counter = itertools.count(1)
        self.active_threads = {}
        self.active_threads_lock = threading.Lock()
        self.clients_requests = {}
        self.clients_requests_lock = threading.Lock()

    @staticmethod
    def _close_socket(sock: socket.socket):
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except Exception:
            pass
        try:
            sock.close()
        except Exception:
            pass

    def _sigterm_handler(self, _signum, _frame):
        logging.info("SIGTERM signal received, proceed to shutdown the service...")
        self.is_running = False
        if self.server_socket:
            try:
                self.server_socket.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass

    def _close(self):
        deadline = time.monotonic() + self._TIMEOUT

        for input_queue in self.input_queues.values():
            try:
                input_queue.stop_consuming_threadsafe()
            except Exception:
                logging.warning("An error occurred while attempting to stop consuming from the input queue")

        with self.active_threads_lock:
            active_threads = list(self.active_threads.values())

        logging.info(f"Waiting up to {self._TIMEOUT} seconds for {len(active_threads)} active threads to stop")
        for thread in active_threads:
            remaining = max(0.0, deadline - time.monotonic())
            if remaining <= 0:
                break
            thread.join(timeout=remaining)

        remaining_threads = [thread.name for thread in active_threads if thread.is_alive()]
        if remaining_threads:
            logging.warning(f"Shutdown timed out with still {len(remaining_threads)} active threads")

        with self.clients_requests_lock:
            for client in self.clients_requests.values():
                client.close()

        if self.publisher.stop(timeout=max(0.0, deadline - time.monotonic())):
            logging.warning(f"Shutdown timed out with still one active thread")
        else:
            logging.info("All active threads stopped")

        for input_queue in self.input_queues.values():
            try:
                input_queue.close()
            except Exception:
                logging.warning("An error occurred while attempting to close the input queue")

        logging.info("All resources have been released; goodbye")

    def _publish_eof(self, req_id: int, seq_num: dict, articles_sent: int):
        for queue in (FILTER_QUEUE, WORD_READER_QUEUE):
            message_id = next(seq_num[queue])
            self.publisher.publish_queue(
                queue=f"{queue}_0",
                message=message_protocol.internal.serialize(
                    opcode=message_protocol.OPCODE_EOF,
                    message_id=message_id,
                    req_id=req_id,
                    message=articles_sent,
                ),
            )

    def _publish_records(self, queue: str, req_id: int, seq_num: itertools.count, records: list):
        max_message_size = message_protocol.MAX_RABBITMQ_MESSAGE_SIZE
        batch, batch_size = [], ENVELOPE_OVERHEAD

        for record in records:
            record_size = len(json.dumps(record).encode(message_protocol.ENCODING)) + 2

            if batch and (len(batch) >= BATCH_SIZE or batch_size + record_size > max_message_size):
                message_id = next(seq_num)
                self.publisher.publish_queue(
                    queue=f"{queue}_{message_id % SHARDS[queue]}",
                    message=message_protocol.internal.serialize(
                        opcode=message_protocol.OPCODE_DATA,
                        message_id=message_id,
                        req_id=req_id,
                        batches=len(batch),
                        message=batch,
                    ),
                )
                batch, batch_size = [], ENVELOPE_OVERHEAD

            if ENVELOPE_OVERHEAD + record_size > max_message_size:
                raise ValueError(
                    f"Serialized message for req_id={req_id} exceeds "
                    f"RabbitMQ's {max_message_size}-byte limit"
                )

            batch.append(record)
            batch_size += record_size

        if batch:
            message_id = next(seq_num)
            self.publisher.publish_queue(
                queue=f"{queue}_{message_id % SHARDS[queue]}",
                message=message_protocol.internal.serialize(
                    opcode=message_protocol.OPCODE_DATA,
                    message_id=message_id,
                    req_id=req_id,
                    batches=len(batch),
                    message=batch,
                ),
            )
 
    def _publish_data(self, req_id: int, seq_num: dict, batches: int, payload: bytes):
        logging.debug(f"Upload {batches} messages for req_id={req_id}")

        filter_records, reader_records = (
            message_protocol.articles.project_batches(payload, batches)
        )

        for queue, records in (
            (FILTER_QUEUE, filter_records),
            (WORD_READER_QUEUE, reader_records),
        ):
            self._publish_records(queue=queue, req_id=req_id, seq_num=seq_num[queue], records=records)

    def _upload(self, req_id: int, client_req: client.Client, client_socket: socket.socket):
        logging.info("Started upload for req_id=%s", req_id)
        thread_key = f"{self._HANDLE_CLIENT_REQUEST_PREFIX}-{req_id}"
        try:
            # Reconnection closes the previous socket. Wait until its uploader
            # finishes publishing a batch before reporting accepted progress.
            with client_req.upload_lock:
                if not client_req.start_session(client_socket):
                    return
                self._receive_upload(req_id, client_req, client_socket)
        except Exception:
            if client_req.client_socket is client_socket:
                if self.is_running:
                    logging.exception(f"Failed to upload data for req_id={req_id}")
                self._close_socket(client_socket)
        finally:
            with self.active_threads_lock:
                if self.active_threads.get(thread_key) is threading.current_thread():
                    del self.active_threads[thread_key]

    def _receive_upload(self, req_id, client_req, client_socket):
        while self.is_running:
            if client_req.client_socket is not client_socket:
                return
            opcode, batches, payload = (
                message_protocol.external.recv_message(client_socket)
            )
            if opcode == message_protocol.OPCODE_ACK:
                if batches != 0 or payload or not all(client_req.jobs.values()):
                    raise ValueError("Invalid completion ACK")
                with self.clients_requests_lock:
                    self.clients_requests.pop(req_id, None)
                client_req.close()
                return
            if opcode == message_protocol.OPCODE_EOF:
                if batches != 0 or payload:
                    raise ValueError("Invalid upload EOF")
                if client_req.eof_sent:
                    logging.warning(
                        f"Duplicate OPCODE_EOF received for req_id={req_id}; ignoring"
                    )
                    continue
                logging.info(
                    f"Upload completed for req_id={req_id}; articles_sent={client_req.articles_sent}"
                )
                self._publish_eof(req_id, client_req.seq_num, client_req.articles_sent)
                client_req.record_eof_sent()
            elif opcode == message_protocol.OPCODE_DATA:
                if client_req.eof_sent:
                    raise ValueError("DATA received after upload EOF")
                self._publish_data(req_id, client_req.seq_num, batches, payload)
                client_req.record_articles_sent(batches)
            else:
                logging.warning(
                    f"Received unexpected opcode={opcode} while uploading req_id={req_id}",
                )

    def _download(self, job_id, message, ack, nack):
        req_id = None
        try:
            opcode, message_id, req_id, batches, messages = (
                message_protocol.internal.deserialize(message)
            )

            with self.clients_requests_lock:
                client_req = self.clients_requests.get(req_id, None)

            if not client_req:
                if self.is_running:
                    logging.warning(
                        f"Discarding response for inactive req_id={req_id} from job_id={job_id}",
                    )
                ack() # client no longer exists, but we still ack the message
                return

            if client_req.record_message((job_id, message_id)):
                logging.warning(
                    f"Discarding duplicate message_id={message_id} for req_id={req_id} from job_id={job_id}"
                )
                ack()
                return

            if opcode == message_protocol.OPCODE_DATA:
                message_bytes = job_format(job_id, messages)
                client_req.send(
                    opcode=message_protocol.OPCODE_DATA,
                    batches=batches,
                    message=message_bytes,
                )
            elif opcode == message_protocol.OPCODE_EOF:
                finished = client_req.record_job_finished(job_id)
                logging.info(f"The job_{job_id} has finished for req_id={req_id}")
                if finished:
                    logging.info(
                        f"All jobs finished for req_id={req_id}; "
                        f"time elapsed={client_req.elapsed_time():.3f} seconds"
                    )

                    client_req.send(
                        opcode=message_protocol.OPCODE_EOF,
                        batches=0,
                        message=b""
                    )
            else:
                logging.warning(
                    f"Received unexpected opcode={opcode} for req_id={req_id} from job_id={job_id}",
                )
            ack()
        except client.ClientSendError:
            if self.is_running:
                logging.exception(
                    f"Failed to send response to req_id={req_id} from job_id={job_id}",
                )
            nack()
        except Exception:
            if self.is_running:
                logging.exception(
                    f"Failed to process response for req_id={req_id} from job_id={job_id}",
                )
            nack()

    def _handle_client_request(self, client_socket: socket.socket):
        try:
            opcode, _, payload = message_protocol.external.recv_message(client_socket)
        except Exception:
            if self.is_running:
                logging.exception("Failed to receive OPCODE_HELLO from client")
            client_socket.close()
            return

        if opcode != message_protocol.OPCODE_HELLO or not payload:
            logging.warning(f"Expected OPCODE_HELLO with non-empty payload, received opcode={opcode}; closing connection")
            client_socket.close()
            return

        client_id = payload
        with self.clients_requests_lock:
            existing = next(
                (
                    (rid, c)
                    for rid, c in self.clients_requests.items()
                    if c.client_id == client_id
                ),
                None,
            )
            if existing is not None:
                req_id, client_req = existing
                client_req.reconnect(client_socket)
                logging.info(f"Reconnected client_id={client_id!r}; reusing req_id={req_id}")
            else:
                req_id = next(self.req_counter)
                client_req = client.Client(
                    client_socket=client_socket,
                    jobs=JOBS,
                    client_id=client_id,
                    queues=(FILTER_QUEUE, WORD_READER_QUEUE),
                )
                self.clients_requests[req_id] = client_req
                logging.info(f"Accepted client connection; assigned req_id={req_id}, client_id={client_id!r}")

        thread = threading.Thread(
            target=self._upload,
            args=(req_id, client_req, client_socket),
            name=f"{self._HANDLE_CLIENT_REQUEST_PREFIX}-{req_id}"
        )

        with self.active_threads_lock:
            self.active_threads[f"{self._HANDLE_CLIENT_REQUEST_PREFIX}-{req_id}"] = thread

        thread.start()

    def _handle_client_response(self):
        for job_id, queue in self.input_queues.items():
            callback = functools.partial(self._download, job_id=job_id)
            thread = threading.Thread(
                target=queue.start_consuming,
                args=(callback,),
                name=f"{self._HANDLE_CLIENT_RESPONSE_PREFIX}-{job_id}"
            )

            with self.active_threads_lock:
                self.active_threads[f"{self._HANDLE_CLIENT_RESPONSE_PREFIX}-{job_id}"] = thread

            thread.start()

    def start(self):
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
                self.server_socket = server_socket
                server_socket.bind((self.server_host, self.server_port))
                server_socket.listen()

                logging.info("Listening to connections")
                self._handle_client_response()
                while self.is_running:
                    try:
                        client_socket, _ = server_socket.accept()
                    except OSError:
                        if self.is_running:
                            logging.critical("An unexpected error occurred while running the service", exc_info=True)
                            raise
                        logging.warning("Interrupted by the SIGTERM")
                        return
                    self._handle_client_request(client_socket)
        finally:
            self._close()

def main():
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s [%(levelname)s] %(threadName)s: %(message)s"
    )
    logging.getLogger("pika").propagate = False
    try:
        Gateway(HOST, PORT).start()
    except Exception:
        return 2
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
