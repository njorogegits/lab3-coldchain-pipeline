import json, sqlite3
from datetime import datetime, timezone
from kafka import KafkaConsumer, KafkaProducer, TopicPartition, OffsetAndMetadata

WINDOW_S = 300      # 5-minute tumbling windows
LATENESS_S = 60     # allowed lateness (watermark delay)
MIN_READINGS = 6    # fewer readings than this -> INSUFFICIENT DATA
BREACH_C = 8.0      # breach if min temp in window is above this

db = sqlite3.connect("coldchain.db")
db.execute("""CREATE TABLE IF NOT EXISTS windows (
    device_id TEXT, window_start TEXT, window_end TEXT,
    avg_c REAL, min_c REAL, max_c REAL, n INTEGER, status TEXT,
    last_event_time TEXT, processed_at TEXT,
    PRIMARY KEY (device_id, window_start))""")
db.execute("""CREATE TABLE IF NOT EXISTS late_events (
    event_id TEXT PRIMARY KEY, device_id TEXT, event_time TEXT, arrived_at TEXT)""")
db.commit()

consumer = KafkaConsumer(
    "cold_chain", bootstrap_servers="localhost:9092",
    group_id="coldchain-processor", enable_auto_commit=False,
    auto_offset_reset="earliest",
    value_deserializer=lambda b: json.loads(b))
late_producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode())

open_windows = {}   # (device_id, window_start_epoch) -> dict of running stats
next_offset = {}    # TopicPartition -> last consumed offset + 1
state = {"max_t": None}   # latest event_time seen, in epoch seconds

# ---------- helpers (done) ----------
def to_epoch(iso):
    return datetime.fromisoformat(iso).timestamp()

def iso(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).astimezone().isoformat(timespec="seconds")

def now_iso():
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="milliseconds")

def write_window(device_id, ws, stats, status):
    """Idempotent upsert: reprocessing the same window overwrites, never duplicates."""
    db.execute("""INSERT OR REPLACE INTO windows VALUES (?,?,?,?,?,?,?,?,?,?)""",
        (device_id, iso(ws), iso(ws + WINDOW_S),
         stats["sum"] / stats["n"], stats["min"], stats["max"], stats["n"],
         status, stats["last_event_time"], now_iso()))
    db.commit()

def handle_late(e):
    late_producer.send("cold_chain_late", value=e)
    db.execute("INSERT OR IGNORE INTO late_events VALUES (?,?,?,?)",
               (e["event_id"], e["device_id"], e["event_time"], now_iso()))
    db.commit()
    print("LATE ->", e["device_id"], e["event_time"])

def make_offset(o):
    try:
        return OffsetAndMetadata(o, "")
    except TypeError:                     # newer kafka-python versions
        return OffsetAndMetadata(o, "", -1)

def safe_commit():
    """Per partition, commit the lowest offset an open window still needs."""
    offsets = {}
    for tp, nxt in next_offset.items():
        needed = [w["first"][tp] for w in open_windows.values() if tp in w["first"]]
        offsets[tp] = make_offset(min(needed) if needed else nxt)
    consumer.commit(offsets)

# ---------- YOUR PART (the core logic) ----------
def window_start(epoch):
    """TODO 1: return the start (epoch seconds) of the 5-minute window containing epoch.
    Hint: round down to a multiple of WINDOW_S."""
    raise NotImplementedError

def watermark():
    """TODO 2: return the current watermark in epoch seconds.
    Hint: latest event_time seen minus LATENESS_S. What should it be before any event arrives?"""
    raise NotImplementedError

def add_to_window(e, t, ws, tp, offset):
    """TODO 3: add this reading to open_windows[(device_id, ws)].
    Create the window if it doesn't exist yet. Keep: sum, n, min, max, last_event_time,
    and first = {tp: offset} (only record the FIRST offset seen per partition)."""
    raise NotImplementedError

def close_ready():
    """TODO 4: close every open window whose end <= watermark().
    For each: pick status -> 'INSUFFICIENT' if n < MIN_READINGS,
    'BREACHED' if min > BREACH_C, otherwise 'OK'. Call write_window(...), then delete it
    from open_windows. (Alerting comes later; just print the status for now.)"""
    raise NotImplementedError

# ---------- main loop (done) ----------
print("Consumer running. Ctrl+C to stop.")
for msg in consumer:
    e = msg.value
    tp = TopicPartition(msg.topic, msg.partition)
    next_offset[tp] = msg.offset + 1

    t = to_epoch(e["event_time"])
    ws = window_start(t)

    if ws + WINDOW_S <= watermark():       # its window already closed -> too late
        handle_late(e)
    else:
        add_to_window(e, t, ws, tp, msg.offset)

    if state["max_t"] is None or t > state["max_t"]:
        state["max_t"] = t                 # watermark only ever moves forward

    close_ready()
    safe_commit()
