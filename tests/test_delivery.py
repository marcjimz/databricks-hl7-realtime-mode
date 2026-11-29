"""hl7rt.delivery with a fake producer and an in-memory Store: a failing app's notifications are parked in order while
the healthy apps keep delivering; the drainer replays them in order once the destination is back; block mode holds
the batch until everything is acked and never raises; a batch waits PARK_S for any app and no longer, and a message
parked while in flight is delivered once however its late ack races the drainer."""

import threading
import time
import uuid

import pytest

from hl7rt import delivery


class FakeProducer:
    """confluent-kafka's Producer as delivery uses it. A message reaches the destination (delivered) when it's due,
    whether or not anyone polls, as librdkafka's own thread sends it; its report runs in the next poll, as a delivery
    callback does."""

    def __init__(self):
        self.broken, self.deleted, self._queue, self._reports, self.lock = set(), set(), [], [], threading.Lock()
        self._delivered = []
        self.slow = {}  # topic -> seconds before its acks arrive (delivered, late)
        self.late = {}  # value -> seconds before its ack, for its next produce only (one message in flight for long)
        self.hung = set()  # topics whose messages get no report at all (a hung connection) until expire()

    def _advance(self):  # under self.lock: what the destination has by now
        now, keep = time.monotonic(), []
        for e in self._queue:
            due, topic, value, cb = e
            if due > now or topic in self.hung:
                keep.append(e)
            elif topic in self.broken:
                self._reports.append((cb, "UNKNOWN_TOPIC_OR_PART"))
            else:
                self._delivered.append((topic, value))
                self._reports.append((cb, None))
        self._queue = keep

    @property
    def delivered(self):
        with self.lock:
            self._advance()
            return list(self._delivered)

    def __len__(self):  # messages and reports still outstanding, as len(Producer)
        with self.lock:
            self._advance()
            return len(self._queue) + len(self._reports)

    def produce(self, topic, key=None, value=None, headers=None, on_delivery=None):
        if topic in self.deleted:  # what confluent-kafka does once metadata says the topic is gone
            raise RuntimeError('KafkaError{code=_UNKNOWN_TOPIC,val=-188,str="Unable to produce message"}')
        with self.lock:
            due = time.monotonic() + self.slow.get(topic, 0) + self.late.pop(value, 0)
            self._queue.append((due, topic, value, on_delivery))

    def poll(self, timeout=0):
        with self.lock:
            self._advance()
            reports, self._reports = self._reports, []
        for cb, err in reports:
            cb(err, None)
        time.sleep(min(timeout, 0.01))

    def expire(self):
        """What librdkafka does at message.timeout.ms: every message held on a hung connection fails."""
        with self.lock:
            held = [e for e in self._queue if e[1] in self.hung]
            self._queue = [e for e in self._queue if e[1] not in self.hung]
        for _, _, _, cb in held:
            cb("Local: Message timed out", None)


class Tables:
    """What a Store keeps in Lakebase (B2's pending and app_delivery tables), shared by every session."""

    def __init__(self):
        self.pending, self.seq, self.states, self.locks, self.lock = [], 0, [], {}, threading.Lock()


class FakeStore:
    """delivery.Store in memory. One FakeStore is one database session: like Postgres advisory locks, its locks are
    re-entrant within the session and exclusive across sessions."""

    def __init__(self, tables=None, fail_states=False):
        self.t, self.fail_states, self.threads = tables or Tables(), fail_states, []

    def _use(self):
        self.threads.append(threading.current_thread().name)

    def park(self, msgs):
        self._use()
        with self.t.lock:
            for m in msgs:
                self.t.seq += 1
                self.t.pending.append((self.t.seq, m.app, m.topic, m.key, m.value, m.nid, m.binding))

    def head(self, app, n):
        self._use()
        with self.t.lock:
            return [(s, t, k, v, nid, b) for s, a, t, k, v, nid, b in self.t.pending if a == app][:n]

    def delete_seqs(self, seqs):
        self._use()
        with self.t.lock:
            self.t.pending = [r for r in self.t.pending if r[0] not in set(seqs)]

    def delete_nids(self, app, nids):
        self._use()
        with self.t.lock:
            self.t.pending = [r for r in self.t.pending if not (r[1] == app and r[5] in set(nids))]

    def apps_with_pending(self):
        self._use()
        with self.t.lock:
            return sorted({r[1] for r in self.t.pending})

    def set_state(self, app, state, pending):
        self._use()
        if self.fail_states:
            raise ConnectionError("Lakebase: network error")
        with self.t.lock:
            self.t.states.append((app, state, pending))

    def try_lock(self, key):
        self._use()
        with self.t.lock:
            if self.t.locks.get(key, self) is not self:
                return False
            self.t.locks[key] = self
            return True

    def unlock(self, key):
        self._use()
        with self.t.lock:
            if self.t.locks.get(key) is self:
                del self.t.locks[key]


def msgs(app, topic, n, start=0):
    return [delivery.Msg(app, topic, None, f"{app}-{i}", [], f"{app}-{i}", "b") for i in range(start, start + n)]


@pytest.fixture
def lane():
    return f"test:{uuid.uuid4().hex[:8]}"  # drainer claims are process-wide: each test has its own lane


@pytest.fixture(autouse=True)
def quick(monkeypatch):
    """Short waits for the behaviour tests; the isolation tests below undo these and run at the deployed constants."""
    for name, value in (("PARK_S", 0.3), ("PROBE_S", 0.1), ("DRAIN_MIN_S", 0.0), ("BACKOFF_MAX_S", 0.2)):
        monkeypatch.setattr(delivery, name, value)


def wait_for(cond, s=5):
    end = time.time() + s
    while time.time() < end and not cond():
        time.sleep(0.02)
    return cond()


def park(producer_for, store, lane, drain_store=None):
    return delivery.Delivery(producer_for, store, drain_store, "park", lane)


def test_a_failing_app_is_parked_in_order_and_the_healthy_app_keeps_delivering(lane):
    p, s = FakeProducer(), FakeStore()
    d = park(lambda app: p, s, lane)
    p.broken.add("hub-a")
    t = time.monotonic()
    stats = d.publish(msgs("a", "hub-a", 3) + msgs("b", "hub-b", 3))
    assert time.monotonic() - t < 1 and stats == {"delivered": 3, "parked": 3}
    assert d.state["a"] == "OPEN" and [v for _, v in p.delivered] == ["b-0", "b-1", "b-2"]

    t = time.monotonic()
    d.publish(msgs("a", "hub-a", 2, start=3) + msgs("b", "hub-b", 2, start=3))  # A open: parked without waiting
    assert time.monotonic() - t < 0.2
    assert [r[4] for r in s.t.pending] == ["a-0", "a-1", "a-2", "a-3", "a-4"]

    p.broken.clear()  # A's hub is back: the drainer replays in order, then A is back in line
    assert wait_for(lambda: d.state["a"] == "CLOSED")
    assert [v for _, v in p.delivered if v.startswith("a")] == [f"a-{i}" for i in range(5)] and not s.t.pending
    d.publish(msgs("a", "hub-a", 1, start=5))
    assert p.delivered[-1] == ("hub-a", "a-5")
    assert ("a", "OPEN", 0) in s.t.states and s.t.states[-1][:2] == ("a", "CLOSED")


def test_block_holds_the_batch_until_the_destination_is_back(lane):
    p, s = FakeProducer(), FakeStore()
    d = delivery.Delivery(lambda app: p, s, None, "block", lane)
    p.broken.add("hub-a")
    threading.Timer(1.0, p.broken.clear).start()
    t = time.monotonic()
    stats = d.publish(msgs("a", "hub-a", 4))
    assert time.monotonic() - t >= 1.0 and stats["delivered"] == 4 and stats["attempts"] >= 2
    assert sorted(v for _, v in p.delivered) == [f"a-{i}" for i in range(4)] and not s.t.pending
    assert ("a", "BLOCKED", 4) in s.t.states and d.state["a"] == "CLOSED"


def test_block_waits_out_a_deleted_hub_without_raising(lane):
    p, s = FakeProducer(), FakeStore()
    d = delivery.Delivery(lambda app: p, s, None, "block", lane)
    p.deleted.add("hub-a")
    threading.Timer(1.0, p.deleted.clear).start()  # recreated
    stats = d.publish(msgs("a", "hub-a", 3))
    assert stats["delivered"] == 3 and sorted(v for _, v in p.delivered) == ["a-0", "a-1", "a-2"]
    assert d.state["a"] == "CLOSED"


def test_block_never_raises_when_the_store_or_the_producer_fails(lane):
    p, s = FakeProducer(), FakeStore(fail_states=True)  # every state write fails (Lakebase down)
    made = []

    def producer_for(app):  # the producer can't be built at first either (a token error, say)
        made.append(app)
        if len(made) < 3:
            raise RuntimeError("no token")
        return p

    d = delivery.Delivery(producer_for, s, None, "block", lane)
    p.broken.add("hub-a")
    threading.Timer(0.8, p.broken.clear).start()
    stats = d.publish(msgs("a", "hub-a", 2))
    assert stats["delivered"] == 2 and stats["attempts"] >= 3 and d.errors > 0
    assert sorted(v for _, v in p.delivered) == ["a-0", "a-1"]


def test_park_parks_a_deleted_hub_and_drains_once_it_is_recreated(lane):
    p, s = FakeProducer(), FakeStore()
    d = park(lambda app: p, s, lane)
    p.deleted.add("hub-a")
    stats = d.publish(msgs("a", "hub-a", 2) + msgs("b", "hub-b", 2))
    assert stats == {"delivered": 2, "parked": 2} and d.state["a"] == "OPEN"
    time.sleep(0.3)  # the drainer's probes hit the refused produce and keep going
    d.publish(msgs("a", "hub-a", 1, start=2))
    p.deleted.clear()
    assert wait_for(lambda: d.state["a"] == "CLOSED")
    assert [v for _, v in p.delivered if v.startswith("a")] == ["a-0", "a-1", "a-2"] and not s.t.pending


def test_park_keeps_delivering_when_state_writes_fail(lane):
    p, s = FakeProducer(), FakeStore(fail_states=True)
    d = park(lambda app: p, s, lane)
    p.broken.add("hub-a")
    assert d.publish(msgs("a", "hub-a", 2) + msgs("b", "hub-b", 2)) == {"delivered": 2, "parked": 2}
    p.broken.clear()
    assert wait_for(lambda: d.state["a"] == "CLOSED") and not s.t.pending and d.errors > 0


def test_each_app_produces_on_its_own_producer(lane):
    pa, pb, s = FakeProducer(), FakeProducer(), FakeStore()
    d = park({"a": pa, "b": pb}.get, s, lane)
    pa.deleted.add("hub-a")  # A's producer refuses; B's is untouched
    stats = d.publish(msgs("a", "hub-a", 2) + msgs("b", "hub-b", 3))
    assert stats == {"delivered": 3, "parked": 2}
    assert [v for _, v in pb.delivered] == ["b-0", "b-1", "b-2"] and not pa.delivered


def test_a_message_parked_in_flight_and_delivered_late_is_not_sent_twice(lane):
    p, s = FakeProducer(), FakeStore()
    d = park(lambda app: p, s, lane)
    p.slow["hub-b"] = 0.6  # acks arrive after the 0.3 s wait: parked while still in flight
    stats = d.publish(msgs("b", "hub-b", 3))
    assert stats == {"delivered": 0, "parked": 3} and d.state["b"] == "OPEN"
    p.slow.clear()
    d.publish(msgs("b", "hub-b", 2, start=3))  # B open: parked behind them
    assert wait_for(lambda: d.state["b"] == "CLOSED")
    assert [v for _, v in p.delivered] == [f"b-{i}" for i in range(5)] and not s.t.pending  # each once, in order


def test_two_processes_never_replay_the_same_parked_rows(lane):
    p, tables = FakeProducer(), Tables()
    d1, d2 = park(lambda app: p, FakeStore(tables), lane), park(lambda app: p, FakeStore(tables), lane)
    p.broken.add("hub-b")
    d1.publish(msgs("b", "hub-b", 3))
    d2.publish(msgs("b", "hub-b", 3, start=3))  # another process: its own session, the same tables
    assert d1.state["b"] == d2.state["b"] == "OPEN" and len(tables.pending) == 6
    p.broken.clear()
    assert wait_for(lambda: not tables.pending)
    assert sorted(v for _, v in p.delivered) == [f"b-{i}" for i in range(6)]  # each once


def test_two_deliveries_on_one_session_never_replay_the_same_parked_rows(lane):
    """A Postgres advisory lock is re-entrant within its session: two Delivery objects sharing one drain connection
    would both get it. The process-wide claim keeps it to one drainer per (lane, app)."""
    p, drain = FakeProducer(), FakeStore()
    d1, d2 = park(lambda app: p, FakeStore(drain.t), lane, drain), park(lambda app: p, FakeStore(drain.t), lane, drain)
    p.broken.add("hub-b")
    d1.publish(msgs("b", "hub-b", 3))
    d2.publish(msgs("b", "hub-b", 3, start=3))
    p.broken.clear()
    assert wait_for(lambda: not drain.t.pending)
    time.sleep(0.3)
    assert sorted(v for _, v in p.delivered) == [f"b-{i}" for i in range(6)]  # each once


def test_a_batch_racing_the_drainer_closing_the_circuit_loses_nothing(lane, monkeypatch):
    p, s = FakeProducer(), FakeStore()
    d = park(lambda app: p, s, lane)
    d.state["b"] = "DRAINING"  # B's notifications in this batch are held back, to be parked behind the backlog
    real = d._send

    def send_while_the_drainer_closes(msgs, wait, idle=False):  # pending empties and the drainer closes B meanwhile
        d.state["b"] = "CLOSED"
        return real(msgs, wait, idle=idle)

    monkeypatch.setattr(d, "_send", send_while_the_drainer_closes)
    d.publish(msgs("a", "hub-a", 1) + msgs("b", "hub-b", 2))
    assert wait_for(lambda: sorted(v for _, v in p.delivered) == ["a-0", "b-0", "b-1"])


def test_drainers_use_the_shared_store_and_batches_their_own(lane):
    p, batch_store = FakeProducer(), FakeStore()
    drain_store = FakeStore(batch_store.t)
    d = park(lambda app: p, batch_store, lane, drain_store)
    p.broken.update({"hub-a", "hub-b"})
    d.publish(msgs("a", "hub-a", 2) + msgs("b", "hub-b", 2))
    p.broken.clear()
    assert wait_for(lambda: d.state["a"] == d.state["b"] == "CLOSED")
    assert drain_store.threads and all(t.startswith("drain-") for t in drain_store.threads)
    assert not any(t.startswith("drain-") for t in batch_store.threads)


def test_a_restarted_hub_drains_what_the_last_one_parked_before_anything_new(lane):
    p, tables = FakeProducer(), Tables()
    old = park(lambda app: p, FakeStore(tables), lane)
    p.broken.add("hub-b")
    old.publish(msgs("b", "hub-b", 3))  # parked, then the process stops before draining
    assert len(tables.pending) == 3
    old.state["b"] = "STOPPED"  # the old process dies: its drainer exits and its session's lock goes with it
    assert wait_for(lambda: "b" not in old._drainers)
    p.broken.clear()
    new = park(lambda app: p, FakeStore(tables), lane)  # the restarted process: its circuits start CLOSED in memory
    new.resume()
    new.publish(msgs("b", "hub-b", 2, start=3))  # behind the leftovers, not ahead of them
    assert wait_for(lambda: new.state["b"] == "CLOSED" and not tables.pending)
    assert [v for _, v in p.delivered] == [f"b-{i}" for i in range(5)]


def test_rows_parked_while_the_drainer_is_exiting_are_drained(lane, monkeypatch):
    """The drainer closed B's circuit and is releasing its lock (a Lakebase round trip) when a batch that took B as
    DRAINING parks behind it. _drain finds the thread still alive, so the drainer itself has to notice and go again."""
    p, s = FakeProducer(), FakeStore()
    d = park(lambda app: p, s, lane)
    release = d._release

    def slow_release(key):
        time.sleep(0.4)
        release(key)

    monkeypatch.setattr(d, "_release", slow_release)
    p.broken.add("hub-b")
    d.publish(msgs("b", "hub-b", 1))
    p.broken.clear()
    assert wait_for(lambda: d.state["b"] == "CLOSED")  # the drainer is in _release now
    d.state["b"] = "DRAINING"  # a batch took B as DRAINING before the drainer closed it: it parks behind the backlog
    d.publish(msgs("b", "hub-b", 2, start=1))
    assert wait_for(lambda: not s.t.pending and d.state["b"] == "CLOSED", 3)
    assert [v for _, v in p.delivered] == ["b-0", "b-1", "b-2"]


def test_rows_parked_between_the_drainers_empty_probe_and_its_close_are_drained(lane, monkeypatch):
    """OPEN, the drainer probes: nothing parked (B's in-flight acks came late and were flushed). A batch parks before it
    closes the circuit. Closing must re-check under the app lock, or those rows wait for a restart."""
    p, s = FakeProducer(), FakeStore()
    d = park(lambda app: p, s, lane)
    head, once = s.head, []

    def head_racing_a_batch(app, n):
        rows = head(app, n)
        if not rows and not once and threading.current_thread().name.startswith("drain-"):
            once.append(1)
            p.slow.clear()
            d.publish(msgs("b", "hub-b", 2, start=1))  # B is OPEN: parked without being sent
        return rows

    monkeypatch.setattr(s, "head", head_racing_a_batch)
    p.slow["hub-b"] = 0.5  # acks after the 0.3 s wait: parked in flight, then removed by their late acks
    assert d.publish(msgs("b", "hub-b", 1)) == {"delivered": 0, "parked": 1}
    assert wait_for(lambda: not s.t.pending and d.state["b"] == "CLOSED", 3)
    assert [v for _, v in p.delivered] == ["b-0", "b-1", "b-2"]


# -- isolation at the deployed constants ----------------------------------------------------------------------------
class SlowStore(FakeStore):
    """A park is a Lakebase round trip; with many apps in a batch, the apps after the first wait their turn."""

    def __init__(self, delay, tables=None):
        super().__init__(tables)
        self.delay = delay

    def park(self, msgs):
        time.sleep(self.delay)
        super().park(msgs)


def test_one_stuck_destination_holds_a_batch_for_park_s_and_nothing_else(lane, monkeypatch):
    monkeypatch.undo()  # PARK_S as deployed
    for name, value in (("PROBE_S", 0.1), ("SETTLE_S", 0.2), ("SEND_WAIT_S", 0.5), ("DRAIN_MIN_S", 0.0)):
        monkeypatch.setattr(delivery, name, value)  # the drainer's own timings aren't under test here
    p, s = FakeProducer(), FakeStore()
    d = park(lambda app: p, s, lane)
    p.hung.add("hub-x")  # X's connection answers nothing, however long the batch waits
    batch = msgs("x", "hub-x", 3) + msgs("a", "hub-a", 3) + msgs("b", "hub-b", 3) + msgs("c", "hub-c", 3)
    t = time.monotonic()
    stats = d.publish(batch)
    elapsed = time.monotonic() - t
    assert delivery.PARK_S == 2.0 and delivery.PARK_S <= elapsed < delivery.PARK_S + 0.5
    assert stats == {"delivered": 9, "parked": 3}
    assert sorted(v for _, v in p.delivered) == sorted(f"{a}-{i}" for a in "abc" for i in range(3))
    assert [r[4] for r in s.t.pending] == ["x-0", "x-1", "x-2"] and d.state["x"] == "OPEN"
    assert all(d.state.get(a, "CLOSED") == "CLOSED" for a in "abc")
    t = time.monotonic()
    d.publish(msgs("x", "hub-x", 2, start=3) + msgs("a", "hub-a", 1, start=3))  # X open: parked without waiting
    assert time.monotonic() - t < 0.2 and p.delivered[-1] == ("hub-a", "a-3")
    assert [r[4] for r in s.t.pending] == [f"x-{i}" for i in range(5)]
    p.expire()  # X's held messages time out (message.timeout.ms) and its connection answers again
    p.hung.clear()
    assert wait_for(lambda: d.state["x"] == "CLOSED" and not s.t.pending)
    assert [v for _, v in p.delivered if v.startswith("x")] == [f"x-{i}" for i in range(5)]  # in order, once each


def test_a_late_ack_during_the_drainers_settle_on_the_draining_path_is_not_replayed(lane, monkeypatch):
    """Two flows publish for A at once. The first opened A's circuit and its drainer is DRAINING A's backlog while the
    second's notification is still in flight. Its ack arrives after the second's PARK_S wait, during the drainer's
    settle, while that batch is still parking (a Lakebase insert per app, A's first): delivered once, the backlog
    replayed in order once, nothing left parked."""
    monkeypatch.undo()
    for name, value in (("PROBE_S", 0.1), ("SETTLE_S", 0.2), ("SEND_WAIT_S", 0.5), ("DRAIN_MIN_S", 0.1),
                        ("DRAIN_CHUNK", 1)):  # fmt: skip
        monkeypatch.setattr(delivery, name, value)
    pa, pb, s = FakeProducer(), FakeProducer(), SlowStore(1.0)
    d = park({"a": pa, "b": pb}.get, s, lane)
    pa.late["a-0"] = delivery.PARK_S + 0.3  # A's ack comes 0.3 s after the batch stops waiting for it
    pb.hung.add("hub-b")  # B's park keeps the batch busy after A's, as 40 apps' would
    backlog = msgs("a", "hub-a", 33, start=100)  # ~3.3 s of replay at one row per 0.1 s: spans the batch's parking
    real, once = d._send, []

    def send_while_the_other_flow_drains_a(live, wait, idle=False):  # the batch's own send (replays use _send too)
        if not once:
            once.append(1)
            FakeStore.park(s, backlog)  # the first flow's batch opened A and parked these; its drainer replays them
            d.state["a"] = "DRAINING"
            d._drain("a")
        return real(live, wait, idle=idle)

    monkeypatch.setattr(d, "_send", send_while_the_other_flow_drains_a)
    assert d.publish(msgs("a", "hub-a", 1) + msgs("b", "hub-b", 1)) == {"delivered": 0, "parked": 2}
    assert wait_for(lambda: d.state["a"] == "CLOSED" and not [r for r in s.t.pending if r[1] == "a"], 8)
    time.sleep(0.3)  # a replay would be on the wire by now
    a = [v for _, v in pa.delivered]
    assert a.count("a-0") == 1, a  # its late ack delivered it; its parked copy was removed, not replayed
    assert [v for v in a if v != "a-0"] == [f"a-{i}" for i in range(100, 133)]  # the backlog, in order, once
    pb.expire()  # B's connection times out and answers again: its row replays, once
    pb.hung.clear()
    assert wait_for(lambda: d.state["b"] == "CLOSED" and not s.t.pending)
    assert [v for _, v in pb.delivered] == ["b-0"]


def test_producer_config_adds_acks_all_and_the_5s_guard_to_the_event_hubs_settings():
    class Credential:
        def get_token(self, scope):
            return type("T", (), {"token": f"t:{scope}", "expires_on": 123})()

    c = delivery.producer_config("ns", Credential())
    assert c["bootstrap.servers"] == "ns.servicebus.windows.net:9093" and c["sasl.mechanism"] == "OAUTHBEARER"
    assert c["acks"] == "all" and c["request.timeout.ms"] == 5000 and c["message.timeout.ms"] == 10000
    assert c["metadata.max.age.ms"] == 180000 and c["socket.keepalive.enable"] is True  # Microsoft's settings
    assert c["partitioner"] == "murmur2_random"  # the Spark sink's partitioning: same key, same partition
    assert c["oauth_cb"](None) == ("t:https://ns.servicebus.windows.net/.default", 123.0)


def test_an_unknown_mode_is_refused(lane):
    with pytest.raises(ValueError):
        delivery.Delivery(lambda app: None, FakeStore(), None, "drop", lane)


def test_a_busy_app_acking_steadily_is_not_parked(lane, monkeypatch):
    """A catch-up batch (thousands of notifications after a stall) takes an app longer than PARK_S to ack in full; as
    long as acks keep arriving it isn't a stuck destination. Dev 2026-11-29: a flat 2 s parked twenty healthy apps."""
    monkeypatch.undo()
    p, s = FakeProducer(), FakeStore()
    d = park(lambda app: p, s, lane)
    batch = msgs("a", "hub-a", 8)
    for i, m in enumerate(batch):
        p.late[m.value] = 0.5 * (i + 1)  # one ack every half second, the last at 4 s: progress, never a 2 s silence
    t = time.monotonic()
    stats = d.publish(batch)
    elapsed = time.monotonic() - t
    assert stats == {"delivered": 8, "parked": 0} and 3.8 <= elapsed < delivery.PARK_MAX_S
    assert d.state.get("a", "CLOSED") == "CLOSED" and not s.t.pending


def test_a_trickling_app_holds_a_batch_at_most_park_max_s(lane, monkeypatch):
    """Progress that never ends (an ack every 1.5 s for a long time) can't hold every other app forever: PARK_MAX_S."""
    monkeypatch.undo()  # PARK_MAX_S and SETTLE_S as deployed: the settle is what lets A's in-flight acks land first
    for name, value in (("PROBE_S", 0.1), ("DRAIN_MIN_S", 0.0)):
        monkeypatch.setattr(delivery, name, value)
    p, s = FakeProducer(), FakeStore()
    d = park(lambda app: p, s, lane)
    batch = msgs("a", "hub-a", 12) + msgs("b", "hub-b", 2)
    for i, m in enumerate(batch[:12]):
        p.late[m.value] = 1.5 * (i + 1)  # acks at 1.5, 3, ..., 18 s
    t = time.monotonic()
    stats = d.publish(batch)
    elapsed = time.monotonic() - t
    assert delivery.PARK_MAX_S <= elapsed < delivery.PARK_MAX_S + 0.6, elapsed
    assert stats["delivered"] >= 2 + 6 and stats["parked"] == 14 - stats["delivered"]  # B at once, A's first six acks
    assert d.state.get("b", "CLOSED") == "CLOSED"
    assert wait_for(lambda: not s.t.pending and d.state["a"] == "CLOSED", 40)
    assert sorted(v for _, v in p.delivered if v.startswith("a")) == sorted(f"a-{i}" for i in range(12)), "once each"
