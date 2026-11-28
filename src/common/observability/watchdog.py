import random
import socket
import logging
import threading

from enum import Enum, auto
from collections.abc import Callable

from common import message_protocol

GRACE_PHASE = "GRACE_PHASE"
LEADER_PHASE = "LEADER_PHASE"
ELECTION_PHASE = "ELECTION_TIMEOUT"
CANDIDATE_PHASE = "CANDIDATE_PHASE"

class State(Enum):
    CANDIDATE = auto()
    FOLLOWER = auto()
    LEADER = auto()

class Watchdog:
    _GRACE_TIMEOUT = 6.0
    _ELECTION_TIMEOUT = 20.0
    _HEARTBEAT_INTERVAL = 3.0
    
    def __init__(self, host: str, port: int, instances: list):
        self.host = host
        self.port = port + 10000
        self.instances = instances

        self._id = port

        self._peers = {
            peer_port: (peer_host, peer_port + 10000)
            for peer_host, peer_port in instances
            if peer_port != port
        }

        self._send_socket = {}
        self._recv_socket = None
        self._accepted_sockets = []

        self._is_running = False
        self._threads = []
        self._state_lock = threading.RLock()
        self._conn_lock = threading.Lock()

        self._current_term = 1
        self._voted_for = None
        self._votes_recv = None
        self._state = State.FOLLOWER 
        self._election_alarm = random.uniform(0.30, 0.60)

        self._last_seen = {}
        self._node_status = {}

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


    def _send_to_peer(self, peer_id: int, opcode: int, message: bytes, batches: int):
        addr = self._peers.get(peer_id)
        if addr is None:
            return
        with self._conn_lock:
            sock = self._send_socket.get(peer_id)
            if sock is None:
                try:
                    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                    sock.connect(addr)
                    self._send_socket[peer_id] = sock
                except OSError:
                    self._close_socket(sock)
                    return
        try:
            message_protocol.external.send_message(
                client_socket=sock,
                message=message,
                opcode=opcode,
                batches=batches,
            )
        except Exception:
            with self._conn_lock:
                if self._send_socket.get(peer_id) is sock:
                    del self._send_socket[peer_id]
            self._close_socket(sock)

    def _broadcast(self, opcode: int, message: bytes, batches: int):
        for peer_id in self._peers:
            self._send_to_peer(peer_id, opcode, message, batches)


    def _send_vote_response(self, id: int):
        vote_message = message_protocol.batching.batch_messages(
            messages=[
                self._current_term.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
                self._id.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
            ]
        )

        self._send_to_peer(
            peer_id=id,
            opcode=message_protocol.OPCODE_VOTE_RESPONSE,
            message=vote_message,
            batches=2,
        )

    def _recv_vote_response(self, batches: int, payload: bytes):
        term, node_id = self._decode_term_and_id(batches, payload)
        
        if term > self._current_term:
            self._cancel(kind=ELECTION_PHASE)
            
            self._voted_for = None
            self._current_term = term
            self._state = State.FOLLOWER

            self._schedule(
                kind=f"{GRACE_PHASE}_{self._current_term}", # it's either greater or equal
                timeout=self._GRACE_TIMEOUT + self._election_alarm,
                fn=self._send_vote_request
            )
            return

        if self._state != State.CANDIDATE:
            return

        if term < self._current_term:
            logging.warning(
                "Vote response does not belong to this election; expected at least term: %s, received: %s",
                self._current_term,
                term
            )
            return

        logging.debug(
            "Vote received by node_id=%s for term=%s",
            node_id,
            self._current_term
        )

        self._votes_recv.add(node_id)

        majority_votes = len(self.instances) // 2
        if len(self._votes_recv) > majority_votes:
            logging.info(
                "Majority votes received; i'm the new leader",
            )
            self._cancel(kind=ELECTION_PHASE)
            
            self._state = State.LEADER
            self._schedule(
                kind=LEADER_PHASE,
                timeout=self._HEARTBEAT_INTERVAL,
                fn=self._send_heartbeat_request
            )


    def _send_vote_request(self):
        self._current_term += 1
        self._state = State.CANDIDATE

        self._voted_for = self._id
        self._votes_recv = {self._id}

        vote_message = message_protocol.batching.batch_messages(
            messages=[
                self._current_term.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
                self._id.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
            ]
        )

        self._broadcast(
            opcode=message_protocol.OPCODE_VOTE_REQUEST,
            message=vote_message,
            batches=2,
        )
        
        self._schedule(
            kind=ELECTION_PHASE, 
            timeout=self._ELECTION_TIMEOUT, 
            fn=self._send_vote_request
        )

    def _recv_vote_request(self, batches: int, payload: bytes):
        term, id = self._decode_term_and_id(batches, payload)

        if term < self._current_term:
            logging.warning(
                "Vote request does not belong to this election; expected at least term: %s, received: %s",
                self._current_term,
                term
            )
            self._send_vote_response(id)
            return

        if term > self._current_term:
            logging.warning(
                "A vote request was received from a greater term; the vote is granted. Current term: %s, received: %s",
                self._current_term,
                term
            )
            self._cancel(kind=LEADER_PHASE)
            self._cancel(kind=ELECTION_PHASE)
            self._cancel(kind=f"{GRACE_PHASE}_{self._current_term}")

            self._voted_for = None
            self._current_term = term
            self._state = State.FOLLOWER

        if self._voted_for is None:
            self._cancel(kind=f"{GRACE_PHASE}_{self._current_term}")

            self._voted_for = id
            self._send_vote_response(id)

            self._schedule(
                kind=f"{GRACE_PHASE}_{self._current_term}", # it's either greater or equal
                timeout=self._GRACE_TIMEOUT + self._election_alarm,
                fn=self._send_vote_request
            )


    def _send_heartbeat_response(self, id: int):
        heartbeat_message = message_protocol.batching.batch_messages(
            messages=[
                self._current_term.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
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

        if term > self._current_term:
            logging.warning(
                "I'm no longer the current leader; current term: %s, received term: %s",
                self._current_term,
                term
            )
            self._cancel(kind=LEADER_PHASE)

            self._voted_for = None
            self._current_term = term
            self._state = State.FOLLOWER
            
            self._schedule(
                kind=f"{GRACE_PHASE}_{term}", # it's either greater or equal
                timeout=self._GRACE_TIMEOUT + self._election_alarm,
                fn=self._send_vote_request
            )


    def _send_heartbeat_request(self):
        if self._state != State.LEADER:
            self._cancel(LEADER_PHASE)
            return

        heartbeat_message = message_protocol.batching.batch_messages(
            messages=[
                self._current_term.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
                self._id.to_bytes(2, byteorder=message_protocol.ENDIANNESS)
            ]
        )

        self._broadcast(
            opcode=message_protocol.OPCODE_HEARTBEAT_REQUEST,
            message=heartbeat_message,
            batches=2,
        )
        
        self._schedule(
            kind=LEADER_PHASE, 
            timeout=self._HEARTBEAT_INTERVAL, 
            fn=self._send_heartbeat_request
        )

    def _recv_heartbeat_request(self, batches: int, payload: bytes):
        term, id = self._decode_term_and_id(batches, payload)

        if term < self._current_term:
            logging.warning(
                "Heartbeat received does not belong to this term; expected at least: %s, received: %s",
                self._current_term,
                term
            )
            self._cancel(kind=f"{GRACE_PHASE}_{term}")
            self._send_heartbeat_response(id=id)
            return

        if term > self._current_term:
            logging.info(
                "Received heartbeat from a greater term; current term: %s, new term: %s",
                self._current_term,
                term
            )
            self._cancel(kind=f"{GRACE_PHASE}_{self._current_term}")

            self._voted_for = None
            self._current_term = term

        self._state = State.FOLLOWER
        self._send_heartbeat_response(id=id)
        self._schedule(
            kind=f"{GRACE_PHASE}_{term}", # it's either greater or equal
            timeout=self._GRACE_TIMEOUT + self._election_alarm,
            fn=self._send_vote_request
        )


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
                    logging.warning("Unknown watchdog opcode=%s", opcode)
                    continue
                with self._state_lock:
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

        with self._state_lock:
            self._schedule(
                kind=f"{GRACE_PHASE}_{self._current_term}",
                timeout=self._GRACE_TIMEOUT + self._election_alarm,
                fn=self._send_vote_request,
            )

    def close(self, timeout: float = 5.0):
        self._is_running = False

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