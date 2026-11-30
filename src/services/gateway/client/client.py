import json
import time
import socket
import threading
import itertools

from common import message_protocol

class ClientSendError(Exception):
    pass

class Client:

    def __init__(self, client_socket: socket.socket, jobs: int, client_id: bytes = None, queues = ()):
        self.client_id = client_id
        self.client_socket = client_socket
        
        self.send_lock = threading.Lock()
        self.upload_lock = threading.Lock()

        self.ready = False
        self.send_buff = []
        
        self.started_at = time.perf_counter()
        self.finished_at = None

        self.articles_sent = 0
        self.eof_sent = False
        
        self.seq_num = {
            queue: itertools.count(0)
            for queue in queues
        }
        self.jobs = {
            job_id: False
            for job_id in range(1, jobs + 1)
        }
        self.seen_messages = set()
        self.state_lock = threading.Lock()

    def record_message(self, message_id: tuple) -> bool:
        """Returns True if the message was already processed (duplicate), False if it is new."""
        with self.state_lock:
            if message_id in self.seen_messages:
                return True

            self.seen_messages.add(message_id)
            return False

    def record_articles_sent(self, count: int):
        self.articles_sent += count

    def record_eof_sent(self) -> bool:
        """Returns True if EOF was already recorded, False if this is the first time."""
        with self.state_lock:
            if self.eof_sent:
                return True

            self.eof_sent = True
            return False

    def record_job_finished(self, job_id: int):
        with self.state_lock:
            self.jobs[job_id] = True
            finished = all(self.jobs.values())
            if finished and self.finished_at is None:
                self.finished_at = time.perf_counter()

            return finished

    def elapsed_time(self):
        with self.state_lock:
            end_time = self.finished_at or time.perf_counter()
            return end_time - self.started_at

    def send(self, opcode: int, batches: int, message: bytes | str):
        with self.send_lock:
            self.send_buff.append((opcode, batches, message))
            if not self.ready:
                return

            try:
                message_protocol.external.send_message(
                    self.client_socket,
                    message,
                    opcode,
                    batches
                )
            except Exception:
                self.ready = False
                self.close()

    def restore_session(self, client_socket: socket.socket):
        """Send progress before any send_buff, then replay retained output in order."""
        with self.send_lock:
            if self.client_socket is not client_socket:
                return False
            
            message_protocol.external.send_message(
                client_socket=client_socket,
                message=json.dumps({
                    "articles_sent": self.articles_sent,
                    "eof_sent": self.eof_sent
                }),
                opcode=message_protocol.OPCODE_ACK,
                batches=0,
            )
            for opcode, batches, message in self.send_buff:
                message_protocol.external.send_message(
                    client_socket=client_socket,
                    message=message,
                    opcode=opcode,
                    batches=batches
                )
            
            self.ready = True
            return True

    def reconnect(self, new_socket: socket.socket):
        """Replaces the client socket on reconnection and closes the previous socket."""
        old_socket = self.client_socket

        if old_socket and old_socket is not new_socket:
            try:
                old_socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

        with self.send_lock:
            self.client_socket = new_socket
            self.ready = False

        if old_socket and old_socket is not new_socket:
            try:
                old_socket.close()
            except OSError:
                pass

    def close(self):
        try:
            self.client_socket.shutdown(socket.SHUT_RDWR)
        except Exception:
            pass
        try:
            self.client_socket.close()
        except Exception:
            pass
