import time
import docker
import random
import socket
import logging
import threading

from enum import Enum, auto
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor

from common import message_protocol

LEADER_PHASE = "LEADER_PHASE"
ELECTION_PHASE = "ELECTION_TIMEOUT"

class State(Enum):
    CANDIDATE = auto()
    FOLLOWER = auto()
    LEADER = auto()

class Watchdog:
    _CANDIDATE_TIMEOUT = 6.0
    _ELECTION_TIMEOUT = 20.0
    _HEARTBEAT_INTERVAL = 3.0
    _FAILURE_TIMEOUT = 3 * _HEARTBEAT_INTERVAL  # 3 heartbeats without an anwser
    _RESTART_COOLDOWN = 30.0 # Time for the replica to start up
    _STARTUP_GRACE = 60.0 # After starting this node, no one is restarted.
    _HUNG_TIMEOUT = 60.0 # Minimum quiet period for restarting a container that is listed as "running"
    
    def __init__(self, host: str, port: int, instances: list):
        self.host = host
        self.port = port
        self.instances = instances

        self._id = port
        self._recv_socket = None

        self._peers = {
            peer_port: (peer_host, peer_port)
            for peer_host, peer_port in self.instances
            if peer_port != port
        }
        self._peer_locks = {peer_id: threading.Lock() for peer_id in self._peers}

        self._send_socket = {}
        self._accepted_sockets = []
        self._conn_lock = threading.Lock()

        self._is_running = False
        self._threads = []

        self._state_lock = threading.RLock()

        self._pool = ThreadPoolExecutor(
            max_workers=max(2, 2 * len(self._peers)),
            thread_name_prefix="Watchdog-Send",
        )

        self._current_term = 1
        self._voted_for = None
        self._votes_recv = None
        self._state = State.FOLLOWER 

        self._last_seen = {}
        self._last_restart = {}
        self._restarting = set()
        self._started_at = time.monotonic()

        self._timers = {}
        self._timers_lock = threading.Lock()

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

    @staticmethod
    def _decode_term_and_id(batches: int, payload: bytes) -> tuple[int, int]:
        term_bytes, node_id_bytes = message_protocol.batching.unbatch_messages(payload, batches)
        return (
            int.from_bytes(term_bytes, byteorder=message_protocol.ENDIANNESS),
            int.from_bytes(node_id_bytes, byteorder=message_protocol.ENDIANNESS),
        )

    @staticmethod
    def _election_alarm() -> float:
        return random.uniform(0.0, 3.0)

    @staticmethod
    def _is_stale(sock: socket.socket) -> bool:
        sock.setblocking(False)
        try:
            return sock.recv(1, socket.MSG_PEEK) == b""
        except BlockingIOError:
            return False
        except OSError:
            return True
        finally:
            sock.settimeout(1.0)

    @staticmethod
    def _log_send_error(fut):
        if fut.cancelled():
            return
        exc = fut.exception()
        if exc is not None:
            logging.error("Unexpected error sending to a peer", exc_info=exc)


    def _schedule(self, kind: str, timeout: float, fn: Callable):
        def run():
            with self._timers_lock:
                if self._timers.get(kind) is timer:
                    del self._timers[kind]
            try:
                with self._state_lock:
                    fn()
            except Exception:
                logging.exception(f"Timer {kind} failed")

        timer = threading.Timer(timeout, run)
        timer.daemon = True
        with self._timers_lock:
            old = self._timers.get(kind)
            if old:
                old.cancel()
            self._timers[kind] = timer
        timer.start()

    def _cancel(self, kind: str):
        with self._timers_lock:
            timer = self._timers.pop(kind, None)
        if timer:
            timer.cancel()
            logging.debug(f"Cancelled timer kind={kind}")


    def _drop_send_socket(self, peer_id: int, sock: socket.socket):
        with self._conn_lock:
            if self._send_socket.get(peer_id) is sock:
                del self._send_socket[peer_id]
        self._close_socket(sock)

    def _get_send_socket(self, peer_id: int, addr: tuple):
        with self._conn_lock:
            sock = self._send_socket.get(peer_id)

        if sock is not None and self._is_stale(sock):
            logging.info("Connection to peer_%s was closed by the peer; reconnecting", peer_id)
            self._drop_send_socket(peer_id, sock)
            sock = None

        if sock is not None:
            return sock

        logging.debug("I need to connect first to peer_%s in order to send a message", peer_id)
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock.settimeout(1.0)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            sock.setsockopt(
                socket.IPPROTO_TCP,
                getattr(socket, "TCP_USER_TIMEOUT", 18),
                5000,
            )
            sock.connect(addr)
            logging.info(
                "Successfully to connect %s", addr[0],
            )
        except OSError as exc:
            logging.warning(
                "Failed to connect to %s: %s", addr[0], exc,
            )
            self._close_socket(sock)
            return None

        if not self._is_running:
            self._close_socket(sock)
            return None

        with self._conn_lock:
            self._send_socket[peer_id] = sock

        return sock

    def _send_to_peer(self, peer_id: int, opcode: int, message: bytes, batches: int):
        addr = self._peers.get(peer_id)
        if addr is None:
            logging.warning("Unknown peer_%s; skipping it", peer_id)
            return

        lock = self._peer_locks[peer_id]
        if not lock.acquire(blocking=False):
            logging.debug("A send to peer_%s is still in progress; skipping this message", peer_id)
            return

        try:
            sock = self._get_send_socket(peer_id, addr)
            if sock is None:
                return

            try:
                message_protocol.external.send_message(
                    client_socket=sock,
                    message=message,
                    opcode=opcode,
                    batches=batches,
                )
            except Exception as exc:
                logging.warning("The message could not be sent to peer_%s: %s", peer_id, exc)
                self._drop_send_socket(peer_id, sock)
        finally:
            lock.release()

    def _broadcast(self, opcode: int, message: bytes, batches: int):
        for peer_id in self._peers:
            try:
                fut = self._pool.submit(self._send_to_peer, peer_id, opcode, message, batches)
                fut.add_done_callback(self._log_send_error)
            except RuntimeError:
                return


    def _become_leader(self):
        logging.info(
            "Majority votes received; i'm the new leader for the term: %s",
            self._current_term
        )
        self._cancel(kind=ELECTION_PHASE)
        
        self._state = State.LEADER
        now = time.monotonic()
        self._last_seen = {peer_id: now for peer_id in self._peers}

        self._schedule(
            kind=LEADER_PHASE,
            timeout=self._HEARTBEAT_INTERVAL,
            fn=self._send_heartbeat_request
        )

    def _send_vote_response(self, id: int, term: int):
        vote_message = message_protocol.batching.batch_messages(
            messages=[
                term.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
                self._id.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
            ]
        )

        self._send_to_peer(
            peer_id=id,
            opcode=message_protocol.OPCODE_VOTE_RESPONSE,
            message=vote_message,
            batches=2,
        )
        logging.debug(f"VOTE_RESPONSE message has been sended to peer_{id}")

    def _recv_vote_response(self, batches: int, payload: bytes):
        term, node_id = self._decode_term_and_id(batches, payload)
        logging.debug(
            "Received VOTE_RESPONSE from peer_%s with term: %s",
            node_id,
            term,
        )
        
        with self._state_lock:
            if term > self._current_term:
                self._cancel(kind=ELECTION_PHASE)
                
                logging.debug(
                    "The VOTE_RESPONSE received has a greater term: %s, aborting election from peer_%s",
                    term,
                    self._id,
                )

                self._voted_for = None
                self._current_term = term
                self._state = State.FOLLOWER

                self._schedule(
                    kind=ELECTION_PHASE,
                    timeout=self._CANDIDATE_TIMEOUT + self._election_alarm(),
                    fn=self._send_vote_request
                )
                return

            if self._state != State.CANDIDATE:
                return

            if term < self._current_term:
                logging.debug(
                    "VOTE_RESPONSE does not belong to this election; expected at least term: %s, received: %s",
                    self._current_term,
                    term
                )
                return

            logging.debug(
                "VOTE_RESPONSE granted from peer_%s for term: %s",
                node_id,
                self._current_term
            )

            self._votes_recv.add(node_id)
            majority_votes = len(self.instances) // 2
            if len(self._votes_recv) > majority_votes:
                self._become_leader()


    def _send_vote_request(self):
        with self._state_lock:
            if self._state == State.LEADER:
                return

            self._current_term += 1
            self._state = State.CANDIDATE
            self._voted_for = self._id
            self._votes_recv = {self._id}
            
            logging.debug("Starting election as peer_%s with term: %s", self._id, self._current_term)
            vote_message = message_protocol.batching.batch_messages(
                messages=[
                    self._current_term.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
                    self._id.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
                ]
            )

            election_timeout = self._ELECTION_TIMEOUT + self._election_alarm()
            logging.debug(f"Waiting up to {election_timeout} to finish the election")
            self._schedule(
                kind=ELECTION_PHASE, 
                timeout=election_timeout, 
                fn=self._send_vote_request
            )

        self._broadcast(
            opcode=message_protocol.OPCODE_VOTE_REQUEST,
            message=vote_message,
            batches=2,
        )

    def _recv_vote_request(self, batches: int, payload: bytes):
        term, id = self._decode_term_and_id(batches, payload)
        logging.debug(
            "Received VOTE_REQUEST from peer_%s with term: %s", id, term,
        )
        
        reply_term = None

        with self._state_lock:
            if term < self._current_term:
                logging.debug(
                    "VOTE_REQUEST does not belong to this election; expected at least term: %s, received: %s",
                    self._current_term,
                    term
                )
                reply_term = self._current_term
            else:
                if term > self._current_term:
                    logging.debug(
                        "A VOTE_REQUEST was received from a greater term; current term: %s, received: %s",
                        self._current_term,
                        term
                    )
                    self._cancel(kind=LEADER_PHASE)
                    self._cancel(kind=ELECTION_PHASE)

                    self._voted_for = None
                    self._current_term = term
                    self._state = State.FOLLOWER

                if self._voted_for is None:
                    self._voted_for = id
                    logging.debug("Granting VOTE_REQUEST to peer_%s for term: %s", id, self._current_term)
                    reply_term = self._current_term

                    self._schedule(
                        kind=ELECTION_PHASE,
                        timeout=self._CANDIDATE_TIMEOUT + self._election_alarm(),
                        fn=self._send_vote_request
                    )

        if reply_term is not None:
            self._send_vote_response(id, reply_term)


    def _send_heartbeat_response(self, id: int, term: int):
        heartbeat_message = message_protocol.batching.batch_messages(
            messages=[
                term.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
                self._id.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
            ]
        )

        self._send_to_peer(
            peer_id=id,
            opcode=message_protocol.OPCODE_HEARTBEAT_RESPONSE,
            message=heartbeat_message,
            batches=2,
        )

    def _recv_heartbeat_response(self, batches: int, payload: bytes):
        term, id = self._decode_term_and_id(batches, payload)

        with self._state_lock:
            if term > self._current_term:
                logging.debug(
                    "Received OPCODE_HEARTBEAT_RESPONSE, current term: %s, received term: %s; abort being leader",
                    self._current_term,
                    term
                )
                self._cancel(kind=LEADER_PHASE)

                self._voted_for = None
                self._current_term = term
                self._state = State.FOLLOWER
                
                self._schedule(
                    kind=ELECTION_PHASE,
                    timeout=self._CANDIDATE_TIMEOUT + self._election_alarm(),
                    fn=self._send_vote_request
                )
            else:
                self._last_seen[id] = time.monotonic()


    def _send_heartbeat_request(self):
        with self._state_lock:
            if self._state != State.LEADER:
                self._cancel(LEADER_PHASE)
                return

            term = self._current_term
            heartbeat_message = message_protocol.batching.batch_messages(
                messages=[
                    term.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
                    self._id.to_bytes(2, byteorder=message_protocol.ENDIANNESS)
                ]
            )

            self._schedule(
                kind=LEADER_PHASE, 
                timeout=self._HEARTBEAT_INTERVAL, 
                fn=self._send_heartbeat_request
            )
            
            try:
                self._check_replicas()
            except Exception:
                logging.exception("Replica check failed")

        self._broadcast(
            opcode=message_protocol.OPCODE_HEARTBEAT_REQUEST,
            message=heartbeat_message,
            batches=2,
        )

    def _recv_heartbeat_request(self, batches: int, payload: bytes):
        term, id = self._decode_term_and_id(batches, payload)
        reply_term = None

        with self._state_lock:
            if term < self._current_term:
                logging.debug(
                    "OPCODE_HEARTBEAT_REQUEST received does not belong to this term; expected at least: %s, received: %s",
                    self._current_term,
                    term
                )
                reply_term = self._current_term
            else:
                if term > self._current_term:
                    logging.debug(
                        "Received OPCODE_HEARTBEAT_REQUEST from a greater term; current term: %s, new term: %s",
                        self._current_term,
                        term
                    )
                    self._cancel(kind=ELECTION_PHASE)

                    self._voted_for = None
                    self._current_term = term

                self._state = State.FOLLOWER
                self._schedule(
                    kind=ELECTION_PHASE,
                    timeout=self._CANDIDATE_TIMEOUT + self._election_alarm(),
                    fn=self._send_vote_request
                )

                reply_term = self._current_term
        
        if reply_term is not None:   
            self._send_heartbeat_response(id, reply_term)


    def _check_replicas(self):
        now = time.monotonic()

        if now - self._started_at < self._STARTUP_GRACE:
            return

        for peer_id in self._peers:
            silent_for = now - self._last_seen[peer_id]
            if silent_for < self._FAILURE_TIMEOUT:
                continue

            if peer_id in self._restarting:
                continue

            last = self._last_restart.get(peer_id, float("-inf"))
            if now - last < self._RESTART_COOLDOWN:
                continue

            logging.warning(
                "peer_%s has been silent for %.1fs; checking its container", peer_id, silent_for
            )
            self._restarting.add(peer_id)
            self._last_restart[peer_id] = now

            threading.Thread(
                target=self._restart_replica,
                args=(peer_id, self._current_term, silent_for),
                name=f"Restart-{peer_id}",
                daemon=True,
            ).start()

    def _restart_replica(self, peer_id: int, term: int, silent_for: float):
        host, _ = self._peers[peer_id]
        try:
            with self._state_lock:
                still_leader = self._state == State.LEADER and self._current_term == term
                if not still_leader:
                    self._last_restart.pop(peer_id, None)
            if not still_leader:
                logging.info("Skipping restart of %s: I'm no longer the leader of term %s", host, term)
                return

            container = docker.from_env().containers.get(host)
            if container.status == "running":
                if silent_for < self._HUNG_TIMEOUT:
                    logging.info(
                        "%s is running but silent for %.0fs; waiting up to %.0fs before restarting it",
                        host, silent_for, self._HUNG_TIMEOUT,
                    )
                    return
                container.restart(timeout=2)
            else:
                container.start()
            logging.info("Replica %s restarted by leader peer_%s", host, self._id)

            with self._state_lock:
                self._last_seen[peer_id] = time.monotonic()
        except Exception:
            logging.exception("Could not restart replica %s", host)
        finally:
            with self._state_lock:
                self._restarting.discard(peer_id)


    def _handle_peer(self, conn: socket.socket):
        handlers = {
            message_protocol.OPCODE_VOTE_REQUEST: self._recv_vote_request,
            message_protocol.OPCODE_VOTE_RESPONSE: self._recv_vote_response,
            message_protocol.OPCODE_HEARTBEAT_REQUEST: self._recv_heartbeat_request,
            message_protocol.OPCODE_HEARTBEAT_RESPONSE: self._recv_heartbeat_response,
        }
        try:
            while self._is_running:
                opcode, batches, payload = message_protocol.external.recv_message(conn)
                handler = handlers.get(opcode)
                if handler is None:
                    logging.warning(f"Unknown opcode received: {opcode}")
                    continue

                handler(batches, payload)
        except Exception:
            if self._is_running:
                logging.debug("Watchdog peer connection closed")
        finally:
            self._close_socket(conn)

    def _accept_loop(self):
        while self._is_running:
            try:
                conn, _ = self._recv_socket.accept()
            except OSError:
                if self._is_running:
                    logging.exception("Watchdog accept loop failed")
                break
            
            logging.debug("Accepted watchdog peer connection")
            with self._conn_lock:
                self._accepted_sockets.append(conn)
            
            thread = threading.Thread(
                target=self._handle_peer,
                args=(conn,),
                name="Watchdog-Peer",
                daemon=True,
            )

            self._threads.append(thread)
            thread.start()


    def start(self):
        self._is_running = True

        self._recv_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._recv_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._recv_socket.bind((self.host, self.port))
        self._recv_socket.listen()

        accept_thread = threading.Thread(
            target=self._accept_loop,
            name="Watchdog-Accept",
            daemon=True,
        )
        self._threads.append(accept_thread)
        accept_thread.start()

        election_alarm = self._election_alarm()
        logging.debug(
            f"Schedule an {ELECTION_PHASE} in {self._CANDIDATE_TIMEOUT + election_alarm}"
        )

        self._schedule(
            kind=ELECTION_PHASE,
            timeout=self._CANDIDATE_TIMEOUT + election_alarm,
            fn=self._send_vote_request,
        )

    def stop(self, timeout: float = 5.0):
        logging.debug("Closing watchdog id=%s", self._id)
        self._is_running = False
        self._pool.shutdown(wait=False, cancel_futures=True)

        with self._timers_lock:
            for timer in self._timers.values():
                timer.cancel()
            self._timers.clear()

        if self._recv_socket is not None:
            self._close_socket(self._recv_socket)
            self._recv_socket = None

        with self._conn_lock:
            for sock in self._accepted_sockets:
                self._close_socket(sock)
            self._accepted_sockets.clear()

        with self._conn_lock:
            for sock in self._send_socket.values():
                self._close_socket(sock)
            self._send_socket.clear()

        for thread in self._threads:
            if thread.is_alive():
                thread.join(timeout=timeout)
        self._threads.clear()