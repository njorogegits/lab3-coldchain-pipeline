
from alerts import check_temperature_alert
import json
import sqlite3
from datetime import datetime, timezone
from kafka import KafkaConsumer, KafkaProducer, TopicPartition, OffsetAndMetadata

WINDOW_S = 300      # 5-minute tumbling windows
LATENESS_S = 60     # allowed lateness (watermark delay)
MIN_READINGS = 6    # fewer readings than this -> INSUFFICIENT DATA
BREACH_C = 8.0     # breach if min temp in window is above this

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
    "cold_chain",
    bootstrap_servers="localhost:9092",
    group_id="coldchain-processor",
    enable_auto_commit=False,
    auto_offset_reset="earliest",
    value_deserializer=lambda b: json.loads(b)
)

late_producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode()
)

open_windows = {}
next_offset = {}
state = {"max_t": None}


# ---------- HELPERS ----------

def to_epoch(iso):
    return datetime.fromisoformat(iso).timestamp()


def iso(epoch):
    return datetime.fromtimestamp(
        epoch, timezone.utc
    ).astimezone().isoformat(timespec="seconds")


def now_iso():
    return datetime.now(timezone.utc).astimezone().isoformat(
        timespec="milliseconds"
    )


def write_window(device_id, ws, stats, status):
    """Idempotent upsert of a completed window."""
    db.execute(
        """INSERT OR REPLACE INTO windows VALUES (?,?,?,?,?,?,?,?,?,?)""",
        (
            device_id,
            iso(ws),
            iso(ws + WINDOW_S),
            stats["sum"] / stats["n"],
            stats["min"],
            stats["max"],
            stats["n"],
            status,
            stats["last_event_time"],
            now_iso()
        )
    )
    db.commit()


def handle_late(e):
    """Send late events to the late-event topic and record them in SQLite."""
    late_producer.send("cold_chain_late", value=e)

    db.execute(
        "INSERT OR IGNORE INTO late_events VALUES (?,?,?,?)",
        (
            e["event_id"],
            e["device_id"],
            e["event_time"],
            now_iso()
        )
    )

    db.commit()

    print("LATE ->", e["device_id"], e["event_time"])


def make_offset(o):
    try:
        return OffsetAndMetadata(o, "")
    except TypeError:
        return OffsetAndMetadata(o, "", -1)


def safe_commit():
    """Commit offsets while preserving events required by open windows."""
    offsets = {}

    for tp, nxt in next_offset.items():
        needed = [
            w["first"][tp]
            for w in open_windows.values()
            if tp in w["first"]
        ]

        offsets[tp] = make_offset(
            min(needed) if needed else nxt
        )

    consumer.commit(offsets)


# ---------- EVENT-TIME WINDOW LOGIC ----------

def window_start(epoch):
    """Return the clock-aligned start of a 5-minute window."""
    return int(epoch // WINDOW_S) * WINDOW_S


def watermark():
    """Latest event time observed minus allowed lateness."""
    if state["max_t"] is None:
        return float("-inf")

    return state["max_t"] - LATENESS_S


def add_to_window(e, t, ws, tp, offset):
    """Add one temperature event to its device/window aggregate."""
    key = (e["device_id"], ws)

    if key not in open_windows:
        open_windows[key] = {
            "sum": 0.0,
            "n": 0,
            "min": float("inf"),
            "max": float("-inf"),
            "last_event_time": e["event_time"],
            "last_event_epoch": t,
            "first": {}
        }

    stats = open_windows[key]

    temp = float(e["temp_c"])

    stats["sum"] += temp
    stats["n"] += 1

    stats["min"] = min(stats["min"], temp)
    stats["max"] = max(stats["max"], temp)

    if t >= stats["last_event_epoch"]:
        stats["last_event_epoch"] = t
        stats["last_event_time"] = e["event_time"]

    # Preserve the earliest offset needed to rebuild the window.
    stats["first"].setdefault(tp, offset)


def close_ready():
    """Persist and remove windows closed by the current watermark."""
    current_watermark = watermark()

    ready = [
        key
        for key in open_windows
        if key[1] + WINDOW_S <= current_watermark
    ]

    for key in ready:
        device_id, ws = key
        stats = open_windows[key]

        if stats["n"] < MIN_READINGS:
            status = "INSUFFICIENT"

        elif stats["min"] > BREACH_C:
            status = "BREACHED"

        else:
            status = "OK"

        write_window(device_id, ws, stats, status)

        print(
            f"WINDOW CLOSED -> {device_id} "
            f"{iso(ws)} to {iso(ws + WINDOW_S)} "
            f"n={stats['n']} "
            f"avg={stats['sum'] / stats['n']:.2f}C "
            f"min={stats['min']:.2f}C "
            f"max={stats['max']:.2f}C "
            f"status={status}"
        )

        del open_windows[key]


# ---------- MAIN LOOP ----------

print("Consumer running. Ctrl+C to stop.")

for msg in consumer:
    e = msg.value

    # Check for sustained high-temperature alert.
    check_temperature_alert(
        e["device_id"],
        float(e["temp_c"]),
        e["event_time"]
    )

    tp = TopicPartition(msg.topic, msg.partition)

    next_offset[tp] = msg.offset + 1

    t = to_epoch(e["event_time"])
    ws = window_start(t)

    # Handle events arriving after their window has closed.
    if ws + WINDOW_S <= watermark():
        handle_late(e)

    else:
        add_to_window(e, t, ws, tp, msg.offset)

    # Watermark only moves forward.
    if state["max_t"] is None or t > state["max_t"]:
        state["max_t"] = t

    close_ready()

    # Commit offsets safely.
    safe_commit()
