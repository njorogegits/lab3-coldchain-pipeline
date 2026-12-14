# Design Note: Cold-Chain Streaming Pipeline (Track B)

## 1. Event schema
Topic `cold_chain`, keyed by `device_id`, JSON value:

| Field | Example | Purpose |
|---|---|---|
| event_id | uuid4 | Unique ID so duplicates are written only once |
| device_id | CR-M118 | Cold room sensor; also the partition key |
| branch | Nakuru | Location |
| event_time | 2026-12-14T18:00:05+03:00 | When the reading happened (ISO 8601, always with +03:00) |
| temp_c | 9.4 | Temperature reading |
| sent_time | 2026-12-14T18:00:05+03:00 | When the producer sent it (diagnostics) |

Windows use event_time, never arrival time. Latency is measured as
processed_at (when the row is written to the database) minus event_time.

## 2. Simulation plan
- 3 devices: CR-M118 (Nakuru), CR-N032 (Nairobi), CR-E007 (Eldoret).
- One reading per device every 30 s, so 10 readings per 5-minute window.
- Keyed by device_id so each device's history stays ordered inside one partition.
- Injected disorder:
  - Out of order: two adjacent readings swapped (a few seconds apart).
  - Late but acceptable: one reading arrives about 45 s late.
  - Too late: one reading arrives about 3 minutes late.
- A --speed flag compresses simulated time for quick tests. The final latency
  runs and screenshots are done at speed 1 (real time).

## 3. Windowing and watermark
- 5-minute tumbling windows aligned to the clock (18:00-18:05, 18:05-18:10).
  Every reading belongs to exactly one window.
- Allowed lateness: 60 s.
- Watermark = latest event_time seen - 60 s.
- A window closes and is emitted once the watermark passes its end time.
- Events arriving after their window has closed are NOT dropped silently. They
  are written to a `cold_chain_late` topic and counted, so lateness is visible
  and can be reconciled later. They do not change an alert already sent.
- Known limitation: one global watermark. A silent device does not stall the
  others, but a device that falls far behind has all its readings treated as late.

## 4. Sustained-breach rule
Each closed window stores avg, min, max and reading count.
- A window is BREACHED when min(temp_c) > 8.0 C, which means every reading in
  the 5 minutes was above 8 C. That is "sustained", not just a spike.
- A window needs at least 6 of the expected 10 readings. Otherwise it is marked
  INSUFFICIENT DATA and does not raise a breach alert.
- Why not the average: one 11 C reading among values near 5 C pushes the average
  up without any real breach. The min rule ignores isolated spikes.
- One SMS per device per breach episode. The alert re-arms after a window with
  min <= 8.0 C, so a long outage does not send an SMS every 5 minutes.

## 5. Test scenarios (evidence)
| # | Scenario | Expected result |
|---|---|---|
| 1 | Normal operation, temps 3-6 C | No alert; dashboard shows normal averages |
| 2 | One spike to 11 C inside a window of normal readings | No alert (min stays below 8) |
| 3 | All readings above 8 C for a full window | Window flagged BREACHED; one SMS (or console fallback) |
| 4 | Out-of-order and late events around a window boundary | Late-but-acceptable events land in the correct window; too-late events appear in cold_chain_late and the late counter |

## 6. Ops-note seeds
- Broker failure: the producer retries; the consumer reconnects. Use
  `docker compose stop` (not `down`) or add a volume, because removing the
  container deletes the topic data.
- Consumer crash: commit offsets only after the database write succeeds
  (at-least-once). Writes are idempotent upserts keyed on (device_id, window_start),
  so reprocessing never double-counts.
- Replay: after a bug fix, reset the consumer group's offsets to earliest and
  recompute. Idempotent upserts make this safe.
