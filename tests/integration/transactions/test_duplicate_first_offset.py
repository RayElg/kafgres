"""A resent batch and the open transaction's `first_offset`, below produce v12, where a
producer keeps one epoch across its transactions."""

import socket
import struct
import time

import pytest

from conftest import (ADD_PARTITIONS_TO_TXN, BROKER_HOST, BROKER_PORT, END_TXN,
                      INIT_PRODUCER_ID, PRODUCE, Connection, sql)
from support.docker import compose
from support.recordbatch import parse_produce_v3, produce_v3, record_batch
from test_txn_markers import add_partitions_body, consume, end_txn_body

TXN = "late-duplicate-txn"


@pytest.fixture
def topic():
    name = "late-duplicate"
    sql(f"SELECT kafgres_drop_topic('{name}')")
    sql(f"SELECT kafgres_create_topic('{name}', 1)")
    yield name
    sql(f"SELECT kafgres_drop_topic('{name}')")
    sql(f"DELETE FROM kafgres_txns WHERE transactional_id = '{TXN}'")
    sql(f"DELETE FROM kafgres_producers WHERE transactional_id = '{TXN}'")


class Producer:
    def __init__(self, topic):
        self.topic = topic
        self.connect()
        t = TXN.encode()
        resp = self.call(INIT_PRODUCER_ID, 0, struct.pack(">h", len(t)) + t + struct.pack(">i", 600000))
        _, code, self.pid, self.epoch = struct.unpack_from(">ihqh", resp, 4)
        assert code == 0

    def connect(self):
        self.conn = Connection(socket.create_connection((BROKER_HOST, BROKER_PORT), timeout=15))

    def call(self, api, version, body):
        self.conn.send(api, version, 7, body)
        return self.conn.recv()

    def begin(self):
        resp = self.call(ADD_PARTITIONS_TO_TXN, 2,
                         add_partitions_body(TXN, self.pid, self.epoch, self.topic, [0]))
        assert struct.unpack_from(">h", resp, len(resp) - 2) == (0,)

    def produce(self, value, sequence):
        batch = record_batch([value], producer_id=self.pid, producer_epoch=self.epoch,
                             base_sequence=sequence, transactional=True)
        t = TXN.encode()
        body = struct.pack(">h", len(t)) + t + produce_v3(self.topic, 0, batch)[2:]
        _, code, offset = parse_produce_v3(self.call(PRODUCE, 3, body))
        assert code == 0, f"produce answered {code}"
        return offset

    def end(self, committed):
        resp = self.call(END_TXN, 2, end_txn_body(TXN, self.pid, self.epoch, committed))
        assert struct.unpack_from(">h", resp, 8) == (0,)

    def first_offset(self):
        return int(sql(f"SELECT first_offset FROM kafgres_txn_partitions WHERE producer_id = {self.pid}"))


def test_a_late_duplicate_of_a_committed_batch_is_not_aborted_with_the_open_transaction(topic):
    p = Producer(topic)
    p.begin()
    first = p.produce(b"committed", 0)
    p.end(True)

    p.begin()
    assert p.produce(b"committed", 0) == first, "the resend was not answered as a duplicate"
    assert p.first_offset() == -1, "the open transaction starts at the committed batch"
    p.produce(b"aborted", 1)
    p.end(False)
    assert list(consume(topic).values()) == ["committed"]


@pytest.mark.skipif(sql("SHOW kafgres.storage_engine") != "segment",
                    reason="the table engine commits a batch and its rows together")
def test_a_batch_resent_after_a_crash_still_belongs_to_its_open_transaction(topic):
    """The log kept the batch, and the crash lost its window row and `first_offset`."""
    p = Producer(topic)
    p.begin()
    first = p.produce(b"aborted", 0)
    sql(f"""DELETE FROM kafgres_producer_batches WHERE producer_id = {p.pid};
            UPDATE kafgres_txn_partitions SET first_offset = -1 WHERE producer_id = {p.pid};
            UPDATE kafgres_partitions SET window_checkpoint = -1
             WHERE topic_id = (SELECT topic_id FROM kafgres_topics WHERE name = '{topic}')""")
    compose("restart", "postgres", check=True)
    deadline = time.time() + 120
    while True:
        try:
            p.connect()
            again = p.produce(b"aborted", 0)
            break
        except (EOFError, OSError, AssertionError):
            assert time.time() < deadline, "the broker did not come back"
            time.sleep(2)

    assert again == first
    assert p.first_offset() == first, "nothing holds the LSO below the open transaction"
    p.end(False)
    assert consume(topic) == {}
