#!/usr/bin/env python3
"""Bounded sequentially consistent model of cursor-pair reuse.

Run with python3 cpp/tests/models/masked_mpmc_rollover.py. Two producers and two
consumers share two slots. Each epoch lasts one lap to force frequent rollovers.
A grant scan, a claim CAS, completion, and the serialized rollover are separate
scheduling steps. A scan observes the union of the peer masks in one step.
The model checks endpoint bindings and slot ownership. It abstracts the C++
memory orders, per-row loads, payload bytes, and internal steps of the slow lock.
"""

from collections import deque
from typing import NamedTuple


CAPACITY = 2
FULL_MASK = (1 << CAPACITY) - 1
PAIR_COUNT = 5
ROLLOVERS = 6
IDLE, PREPARED, CLAIMED = range(3)


class Endpoint(NamedTuple):
    pair: int = 0
    phase: int = IDLE
    ticket: int = 0
    prepared_epoch: int = 0
    limit: int = 0  # Acquired exclusive upper bound.


class State(NamedTuple):
    epoch: int = 0  # Observer's label, used only for assertions and the search bound.
    pair: int = 0
    write: int = 0
    read: int = 0
    ready: int = 0
    released: int = 0
    writers: tuple = (Endpoint(), Endpoint())
    readers: tuple = (Endpoint(), Endpoint())


class StaleClaim(AssertionError):
    """A resumed CAS successfully claimed a matching ticket from a different epoch."""


def advance(s, writing, index):
    endpoints = s.writers if writing else s.readers
    e = endpoints[index]
    # Any pair that is no longer active closed with both cursors at CAPACITY.
    front = (s.write if writing else s.read) if e.pair == s.pair else CAPACITY
    if e.phase == IDLE:
        if front == CAPACITY:
            if e.pair == s.pair:
                return None
            new = Endpoint(pair=s.pair)  # Adopt the active pair and discard all cached grants.
        else:
            limit = e.limit
            if front >= limit:
                limit = CAPACITY if writing else front
                while limit < CAPACITY and s.ready & (1 << limit):
                    limit += 1
                if limit == front:
                    return None
            new = Endpoint(e.pair, PREPARED, front, s.epoch, limit)
    elif e.phase == PREPARED:
        if front != e.ticket:
            new = Endpoint(pair=e.pair, limit=e.limit)
        else:
            if e.prepared_epoch != s.epoch:
                raise StaleClaim(f"ticket {front} in pair {s.pair}, "
                                 f"prepared in epoch {e.prepared_epoch}, claimed in epoch {s.epoch}")
            bit = 1 << front
            if writing:
                assert not (s.ready & bit)
                s = s._replace(write=front + 1)
            else:
                assert s.ready & bit and not (s.released & bit)
                s = s._replace(read=front + 1)
            new = e._replace(phase=CLAIMED)
    else:
        assert e.pair == s.pair and e.prepared_epoch == s.epoch
        bit = 1 << e.ticket
        if writing:
            s = s._replace(ready=s.ready | bit)
        else:
            s = s._replace(released=s.released | bit)
        new = Endpoint(pair=e.pair, limit=e.limit)

    changed = endpoints[:index] + (new,) + endpoints[index + 1:]
    return s._replace(writers=changed) if writing else s._replace(readers=changed)


def rotate(s, respect_bindings=True):
    if s.write != CAPACITY or s.read != CAPACITY or s.released != FULL_MASK:
        return None
    endpoints = s.writers + s.readers
    assert all(e.phase != CLAIMED for e in endpoints)
    if not any(e.pair == s.pair and e.phase == IDLE for e in endpoints):
        return None  # Maintenance needs a caller bound to the current pair.
    if respect_bindings:
        pinned = {e.pair for e in endpoints}
        pair = next(i for i in range(PAIR_COUNT) if i not in pinned)
    else:
        pair = 1 - s.pair  # Negative control: blind alternation can reuse a pinned pair.
    return State(epoch=s.epoch + 1, pair=pair, writers=s.writers, readers=s.readers)


def explore():
    start = State()
    pending = deque([start])
    visited = {start}
    transitions = 0
    drained = 0
    while pending:
        s = pending.popleft()
        if s.epoch == ROLLOVERS and s.released == FULL_MASK:
            drained += 1
            continue
        successors = []
        for writing, endpoints in ((True, s.writers), (False, s.readers)):
            for index, e in enumerate(endpoints):
                if index and endpoints[index - 1] == e:
                    continue  # Exchangeable endpoints on the same side.
                state = advance(s, writing, index)
                if state is not None:
                    if writing:
                        state = state._replace(writers=tuple(sorted(state.writers)))
                    else:
                        state = state._replace(readers=tuple(sorted(state.readers)))
                    successors.append(state)
        if s.epoch < ROLLOVERS:
            state = rotate(s)
            if state is not None:
                successors.append(state)
        assert successors, f"undrained terminal state: {s}"
        transitions += len(successors)
        for state in successors:
            if state not in visited:
                visited.add(state)
                pending.append(state)
    print(f"Pinned pairs: {len(visited):,} states, {transitions:,} transitions, "
          f"{drained:,} drained terminal states after {ROLLOVERS} rollovers.")


def check_blind_reuse():
    # Keep reader 0 paused after it has acquired proof that ticket 0 is ready.
    # Reader 1 drains both epochs. Writer 0 supplies every item.
    s = State()

    def step(writing, index, count):
        nonlocal s
        for _ in range(count):
            s = advance(s, writing, index)
            assert s is not None

    for epoch in range(2):
        if epoch:
            step(True, 0, 1)   # Rebind to pair 1.
            step(False, 1, 1)
        for ticket in range(CAPACITY):
            step(True, 0, 3)   # Prepare, claim, publish.
            if epoch == 0 and ticket == 0:
                step(False, 0, 1)
            step(False, 1, 3)  # Prepare, claim, retire.
        s = rotate(s, respect_bindings=False)
        assert s is not None

    assert s.ready == 0 and s.read == 0  # Nothing has been published in epoch 2.
    try:
        advance(s, False, 0)
    except StaleClaim as error:
        print(f"Blind two-pair reuse admits an unpublished read: {error}.")
    else:
        raise AssertionError("negative control missed the stale read claim")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("run without -O to enable model assertions")
    check_blind_reuse()
    explore()
