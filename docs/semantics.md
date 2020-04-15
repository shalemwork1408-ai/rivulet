# Semantics

This page is the contract. If the code and this page disagree, the code has a bug.

## Time

Every record carries an **event timestamp**: an `int`, milliseconds since the Unix epoch,
UTC. Rivulet never looks at the wall clock to decide which window a record belongs to.

Windows are half-open intervals `[start, end)`. A window's last timestamp is `end - 1`.

## Watermarks

A watermark `w` is a promise: no record with a timestamp `<= w` is still to come.

Rivulet derives the watermark from the input. With `max_delay = d`, after seeing a largest
timestamp `t` the watermark is `t - d - 1`. So with no delay, a record at `t` closes every
window that ends at or before `t`. The watermark never moves backwards.

The watermark is recomputed after each record has been processed, so a record is judged
against the watermark that was in force when it arrived, never against one it moved itself.

## Firing

A window fires **on time** when the watermark reaches its last timestamp, that is when
`w >= end - 1`. The result has `kind = "on_time"` and `firing = 0`.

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

## End of input

When the input ends, the watermark jumps to the maximum timestamp: every remaining window
fires on time.
