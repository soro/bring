#!/usr/bin/env python3
"""Bounded sequentially consistent model of cursor-pair reuse.

Run with python3 cpp/tests/models/masked_mpmc_rollover.py. Two producers and two
consumers share two slots. Each epoch lasts one lap to force frequent rollovers.
A grant scan, a claim CAS, completion, and a call under the rotation flag are
separate scheduling steps. A caller that rotates also rebinds in that step.
A scan observes the union of the peer masks in one step. The model checks slot
ownership and compares stored binding counts with the pairs held by endpoints.
It abstracts the C++ memory orders, per-row loads, payload bytes, and internal
steps of the slow lock.
"""

from collections import deque
from typing import NamedTuple


CAPACITY = 2
FULL_MASK = (1 << CAPACITY) - 1
ENDPOINT_COUNT = 4
PAIR_COUNT = ENDPOINT_COUNT + 1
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
    binding_counts: tuple = (ENDPOINT_COUNT,) + (0,) * (PAIR_COUNT - 1)


class StaleClaim(AssertionError):
    """A resumed CAS successfully claimed a matching ticket from a different epoch."""


class BindingMismatch(AssertionError):
    """The stored counts disagree with the pairs held by the endpoints."""


def check_binding_counts(s):
    expected = [0] * PAIR_COUNT
    for endpoint in s.writers + s.readers:
        expected[endpoint.pair] += 1
    if s.binding_counts != tuple(expected):
        raise BindingMismatch(f"stored {s.binding_counts}, endpoints hold {tuple(expected)}")


def advance_epoch(s, old_pair, blind_reuse):
    # The flag serializes pair selection and the caller's binding transfer.
    if old_pair == s.pair:
        if s.read != CAPACITY or s.released != FULL_MASK:
            return None
        assert s.write == CAPACITY and all(e.phase != CLAIMED for e in s.writers + s.readers)
        pair = 1 - s.pair if blind_reuse else s.binding_counts.index(0)
        s = s._replace(epoch=s.epoch + 1, pair=pair, write=0, read=0, ready=0, released=0)

    counts = list(s.binding_counts)
    assert counts[old_pair] > 0
    counts[old_pair] -= 1
    counts[s.pair] += 1
    return s._replace(binding_counts=tuple(counts))


def advance(s, writing, index, *, blind_reuse=False):
    endpoints = s.writers if writing else s.readers
    e = endpoints[index]
    # Any pair that is no longer active closed with both cursors at CAPACITY.
    front = (s.write if writing else s.read) if e.pair == s.pair else CAPACITY
    if e.phase == IDLE:
        if front == CAPACITY:
            s = advance_epoch(s, e.pair, blind_reuse)
            if s is None:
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


def explore():
    start = State()
    pending = deque([start])
    visited = {start}
    transitions = 0
    drained = 0
    while pending:
        s = pending.popleft()
        check_binding_counts(s)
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
        assert successors, f"undrained terminal state: {s}"
        transitions += len(successors)
        for state in successors:
            if state not in visited:
                visited.add(state)
                pending.append(state)
    print(f"Pinned pairs: {len(visited):,} states, {transitions:,} transitions, "
          f"{drained:,} drained terminal states after {ROLLOVERS} rollovers.")


def take_steps(s, writing, index, count):
    for _ in range(count):
        s = advance(s, writing, index)
        assert s is not None
    return s


def check_blind_reuse():
    # Keep reader 0 paused after it has acquired proof that ticket 0 is ready.
    # Reader 1 drains both epochs. Writer 0 supplies every item.
    s = State()
    for epoch in range(2):
        if epoch:
            s = take_steps(s, False, 1, 1)  # Adopt the pair writer 0 already rotated to.
        for ticket in range(CAPACITY):
            s = take_steps(s, True, 0, 3)   # Prepare, claim, publish.
            if epoch == 0 and ticket == 0:
                s = take_steps(s, False, 0, 1)
            s = take_steps(s, False, 1, 3)  # Prepare, claim, retire.
        s = advance(s, True, 0, blind_reuse=True)
        assert s is not None

    assert s.ready == 0 and s.read == 0  # Nothing has been published in epoch 2.
    try:
        advance(s, False, 0)
    except StaleClaim as error:
        print(f"Blind two-pair reuse admits an unpublished read: {error}.")
    else:
        raise AssertionError("negative control missed the stale read claim")


def check_lost_binding_transfer():
    # Drop both count updates at rotation. The total is still four, but the new
    # active pair looks free even though the rotating writer now holds it.
    drained = State()
    for _ in range(CAPACITY):
        drained = take_steps(drained, True, 0, 3)
        drained = take_steps(drained, False, 0, 3)
    rebound = advance(drained, True, 0)
    assert rebound is not None and rebound.pair != drained.pair
    check_binding_counts(rebound)
    try:
        check_binding_counts(rebound._replace(binding_counts=drained.binding_counts))
    except BindingMismatch as error:
        print(f"Lost binding transfer detected: {error}.")
    else:
        raise AssertionError("negative control missed the lost binding transfer")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("run without -O to enable model assertions")
    check_blind_reuse()
    check_lost_binding_transfer()
    explore()
