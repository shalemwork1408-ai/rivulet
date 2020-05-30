# Changelog

## 0.1.0 (2020-05-30)

First release.

- Tumbling, sliding and session windows over integer event time.
- Count, Sum, Min, Max, Mean and CountDistinct aggregates.
- Bounded out-of-orderness watermarks, tracked per partition.
- Allowed lateness: late records re-emit their window; expired ones go to a side output.
- Deterministic emission order.
- In-memory and JSON Lines sources.
