# Semantics

This page is the contract. If the code and this page disagree, the code has a bug.

## Time

Every record carries an **event timestamp**: an `int`, milliseconds since the Unix epoch,
UTC ([ADR-0001](decisions/0001-integer-milliseconds.md)). Rivulet never looks at the wall
clock to decide which window a record belongs to.

Windows are half-open intervals `[start, end)`. A window's last timestamp is `end - 1`.

## Windows

| Assigner | Windows of a timestamp `t` |
|---|---|
| `Tumbling(size, offset)` | the one window `[s, s + size)` with `s = offset + k * size` that contains `t` |
| `Sliding(size, slide, offset)` | every window `[s, s + size)` with `s = offset + k * slide` that contains `t`, by start; none if `t` falls in a gap |
| `Session(gap)` | the provisional window `[t, t + gap)`, merged with the key's overlapping windows |

`k` ranges over all integers, negative ones included, so timestamps before the epoch work
like any other. An assigner never returns a window that does not contain `t`.

Two session windows merge when they **overlap**. Touching is not enough: records exactly
`gap` apart are in different sessions. A record that overlaps two sessions bridges them into
one.

## Watermarks

A watermark `w` is a promise: no record with a timestamp `<= w` is still to come
([ADR-0002](decisions/0002-watermark-definition.md)).

Rivulet derives the watermark from the input. With `max_delay = d`, after seeing a largest
timestamp `t` in a partition, that partition's watermark is `t - d - 1`. The pipeline's
watermark is the minimum over partitions that are not idle, and it never moves backwards.
Partitions the source declares up front hold it at the minimum until their first record.

Every record read from the source moves the watermark, including records that a `filter`
or `flat_map` drops. The watermark is recomputed after each record has been processed, so a
record is judged against the watermark that was in force when it arrived, never against one
it moved itself.

## Firing

A window fires **on time** when the watermark reaches its last timestamp, that is when
`w >= end - 1`. The result has `kind = "on_time"`.

`firing` numbers the emissions of one window, from 0. A session that already fired and is
then extended by a late record becomes a new, larger window; it carries the firing count of
the sessions it absorbed, so its emission has `firing >= 1`.

## Lateness

A record is *late* when its windows have already fired. With `allowed_lateness = L`, a window
keeps its state until `w >= end - 1 + L`; until then a late record is still added to it and
the window is emitted again at once, with `kind = "late"` and `firing` one higher than its
last emission. A late record can also create a window that never fired; it is then emitted
with `kind = "late"` and `firing = 0`.

Once `w >= end - 1 + L` the window **expires**: its state is dropped. A record whose windows
have all expired goes to the late side output (`RunResult.late`) and changes nothing.

A record that falls in no window at all (possible with sliding windows whose slide is longer
than their size) is neither counted nor late.

## Order of results

Rivulet is deterministic: the same input and pipeline give the same results, in the same
order, every time.

For each source record, in order:

1. The record goes through the steps. For each record that comes out, the window operator
   emits any `"late"` results it causes, or puts it on the late side output.
2. The watermark is recomputed. If it moved, every window it completes is emitted, ordered
   by `end`, then `start`, then key.

Keys are ordered by `rivulet.keys.key_order`: `None`, then booleans, numbers, strings and
tuples, then anything else by type name and `repr`.

## Aggregates

An aggregate's result depends only on the records in the window, not on the order they
arrived in, with one exception: when two values are equal under `==` but not identical
(`1` and `1.0`), `Min` and `Max` may return either.

## End of input

When the input ends, the watermark jumps to the maximum timestamp: every remaining window
fires on time.
