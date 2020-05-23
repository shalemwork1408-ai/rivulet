"""Property tests: window assignment and the operator against brute force."""

from collections import Counter

from hypothesis import given
from hypothesis import strategies as st

from rivulet.aggregates import Count
from rivulet.pipeline import Pipeline
from rivulet.records import Record
from rivulet.windows import Session, Sliding, Tumbling, Window, merge_windows

timestamps = st.integers(min_value=-(10 ** 12), max_value=10 ** 12)
sizes = st.integers(min_value=1, max_value=10 ** 6)


@given(timestamps, sizes)
def test_tumbling_assigns_exactly_one_containing_window(ts, size):
    (window,) = Tumbling(size).assign(ts)
    assert window.contains(ts)
    assert window.end - window.start == size
    assert window.start % size == 0


@given(timestamps, st.integers(1, 1000), st.integers(1, 1000))
def test_sliding_assigns_every_containing_window(ts, size, slide):
    windows = Sliding(size, slide).assign(ts)
    lowest = (ts - size) - (ts - size) % slide + slide
    expected = [Window(s, s + size) for s in range(lowest, ts + 1, slide)]
    assert windows == expected
    assert all(window.contains(ts) for window in windows)


@given(st.lists(st.tuples(st.integers(-1000, 1000), st.integers(1, 100))))
def test_merge_windows_is_disjoint_and_covers_the_input(pairs):
    windows = [Window(start, start + length) for start, length in pairs]
    merged = merge_windows(windows)
    for left, right in zip(merged, merged[1:]):
        assert left.end <= right.start
    for window in windows:
        assert any(m.start <= window.start and window.end <= m.end for m in merged)


def _shuffled_within(draw, values, bound):
    """Reorder ``values`` so that no record arrives more than ``bound`` late."""
    jitter = [draw(st.integers(0, bound)) for _ in values]
    order = sorted(range(len(values)), key=lambda i: (values[i] + jitter[i], i))
    return [values[i] for i in order]


@st.composite
def disordered_input(draw):
    base = draw(st.lists(st.integers(0, 500), max_size=60))
    delay = draw(st.integers(0, 50))
    return _shuffled_within(draw, sorted(base), delay), delay


def _run(assigner, timestamps, delay):
    records = [Record(None, ts, key=ts % 3) for ts in timestamps]
    pipeline = Pipeline(max_delay=delay).window(assigner).aggregate(Count())
    return pipeline.run(records)


@given(disordered_input(), st.integers(1, 100))
def test_tumbling_counts_match_brute_force(data, size):
    timestamps, delay = data
    out = _run(Tumbling(size), timestamps, delay)
    assert out.late == []
    got = {(r.key, r.window.start): r.value for r in out.results}
    want = Counter((ts % 3, ts - ts % size) for ts in timestamps)
    assert got == dict(want)


@given(disordered_input(), st.integers(1, 100))
def test_session_counts_match_brute_force(data, gap):
    timestamps, delay = data
    out = _run(Session(gap), timestamps, delay)
    assert out.late == []
    want = {}
    for key in range(3):
        mine = sorted(ts for ts in timestamps if ts % 3 == key)
        start = None
        for i, ts in enumerate(mine):
            if start is None or ts - mine[i - 1] >= gap:
                start = ts
                want[(key, start)] = 0
            want[(key, start)] += 1
    got = {(r.key, r.window.start): r.value for r in out.results}
    assert got == want
