import os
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

        self._send_socket = []
        self._recv_socket = None

        self._state = State.FOLLOWER 
        self._voted_for = None
        self._current_term = 1

        self._votes_recv = None

        self._last_seen = {}
        self._node_status = {}

        self._timers = {}
        self._timers_lock = threading.Lock()

        self._election_alarm = random.uniform(0.30, 0.60)

    def _schedule(self, kind: str, timeout: float, fn: Callable):
        def run():
            with self._timers_lock:
                if self._timers.get(kind) is timer:
                    del self._timers[kind]
            try:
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


    def _send_vote_response(self, id: int):
        vote_message = message_protocol.batching.batch_messages(
            messages=[
                self._current_term.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
                self._id.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
            ]
        )

        sock = self._send_socket[id]
        message_protocol.external.send_message(
            client_socket=sock,
            message=vote_message,
            opcode=message_protocol.OPCODE_VOTE_RESPONSE,
            batches=2
        )

    def _recv_vote_response(self, batches: int, payload: bytes):
        term, node_id = message_protocol.batching.unbatch_messages(payload, batches)
        
        if term > self._current_term:
            self._voted_for = None
            self._current_term = term
            self._state = State.FOLLOWER
            self._cancel(ELECTION_PHASE)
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
            self._cancel(ELECTION_PHASE) # Cancel the ELECTION_TIMEOUT

            self._state = State.LEADER
            self._schedule(LEADER_PHASE, self._HEARTBEAT_INTERVAL, self._send_heartbeat_request)


    def _send_vote_request(self):
        self._current_term += 1

        self._voted_for = self._id
        self._votes_recv = {self._id}

        self._state = State.CANDIDATE

        vote_message = message_protocol.batching.batch_messages(
            messages=[
                self._current_term.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
                self._id.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
            ]
        )

        for sock in self._send_socket:
            message_protocol.send_message(
                client_socket=sock,
                message=vote_message,
                opcode=message_protocol.OPCODE_VOTE_REQUEST,
                batches=2
            )
        
        self._schedule(ELECTION_PHASE, self._ELECTION_TIMEOUT, self._send_vote_request)

    def _recv_vote_request(self, batches: int, payload: bytes):
        term, id = message_protocol.batching.unbatch_messages(batches, payload)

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
            self._voted_for = None
            self._current_term = term
            self._state = State.FOLLOWER
            self._cancel(ELECTION_PHASE)
            self._cancel(LEADER_PHASE)

        if self._voted_for is None:
            self._voted_for = id
            self._send_vote_response(id)
            
            self._cancel(GRACE_PHASE)
            self._schedule(GRACE_PHASE, self._GRACE_TIMEOUT + self._election_alarm, self._send_vote_request)


    def _send_heartbeat_response(self, id: int):
        heartbeat_message = message_protocol.batching.batch_messages(
            messages=[
                self._current_term.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
                self._id.to_bytes(2, byteorder=message_protocol.ENDIANNESS),
            ]
        )

        sock = self._send_socket[id]
        message_protocol.external.send_message(
            client_socket=sock,
            message=heartbeat_message,
            opcode=message_protocol.OPCODE_HEARTBEAT_RESPONSE,
            batches=2
        )

    def _recv_heartbeat_response(self, batches: int, payload: bytes):
        term, id = message_protocol.batching.unbatch_messages(batches, payload)

        if term > self._current_term:
            logging.warning(
                "I'm no longer the current leader; current term: %s, received term: %s",
                self._current_term,
                term
            )
            self._voted_for = None
            self._current_term = term
            self._state = State.FOLLOWER
            self._cancel(kind=LEADER_PHASE)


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

        for sock in self._send_socket:
            message_protocol.send_message(
                client_socket=sock,
                message=heartbeat_message,
                opcode=message_protocol.OPCODE_HEARTBEAT_REQUEST,
                batches=2
            )
        
        self._schedule(
            kind=LEADER_PHASE, 
            timeout=self._HEARTBEAT_INTERVAL, 
            fn=self._send_heartbeat_request
        )

    def _recv_heartbeat_request(self, batches: int, payload: bytes):
        term, id = message_protocol.batching.unbatch_messages(payload, batches)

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


    def start(self):
        logging.basicConfig(
            level=os.environ.get("LOG_LEVEL", "INFO").upper(),
            format="%(asctime)s [%(levelname)s] %(threadName)s: %(message)s"
        )
        logging.getLogger("pika").propagate = False
            