# ADR-0002: What a watermark promises

Status: accepted (2020-08)

## Context

"Watermark" means slightly different things in different systems. Some promise that nothing
*before* `w` is still to come, others that nothing *at or before* `w` is. The difference is
one millisecond, and it decides whether a window `[start, end)` fires on the record at `end`
or only on the one after it.

## Decision

A watermark `w` promises that no record with timestamp `<= w` is still to come.

- With bounded out-of-orderness `d`, after a largest timestamp `t` the watermark is
  `t - d - 1`.
- A window `[start, end)` fires when `w >= end - 1`, its last timestamp.
- A record at `ts` is behind the watermark when `ts <= w`.
- With several partitions, the watermark is the minimum over the partitions that are not
  idle. It never moves backwards, even when a partition joins or wakes up behind it.

## Consequences

With `d = 0`, the first record at or after `end` closes `[start, end)`, and a second record
at exactly the same timestamp as the largest one so far is not late. Both match what people
expect when they read the configuration.
