
import sqlite3
from datetime import datetime, timezone

DB = "coldchain.db"
THRESHOLD_C = 8.0
SUSTAINED_SECONDS = 300

def check_temperature_alert(device_id, temperature, event_time):
    """
    Alert when temperature remains continuously above 8°C
    for at least five minutes.
    """
    conn = sqlite3.connect(DB)
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS temperature_alerts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            device_id TEXT,
            alert_time TEXT,
            temperature REAL,
            message TEXT
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS temperature_state (
            device_id TEXT PRIMARY KEY,
            above_since TEXT
        )
    """)

    cur.execute(
        "SELECT above_since FROM temperature_state WHERE device_id=?",
        (device_id,)
    )
    row = cur.fetchone()

    if temperature > THRESHOLD_C:
        if row is None or row[0] is None:
            cur.execute("""
                INSERT OR REPLACE INTO temperature_state
                (device_id, above_since) VALUES (?, ?)
            """, (device_id, event_time))
        else:
            start = datetime.fromisoformat(row[0])
            current = datetime.fromisoformat(event_time)

            duration = (current - start).total_seconds()

            if duration >= SUSTAINED_SECONDS:
                message = (
                    f"ALERT: {device_id} temperature remained "
                    f"above 8°C for {duration:.0f} seconds. "
                    f"Current temperature: {temperature}°C"
                )

                print(message)

                cur.execute("""
                    INSERT INTO temperature_alerts
                    (device_id, alert_time, temperature, message)
                    VALUES (?, ?, ?, ?)
                """, (device_id, event_time, temperature, message))

                # Avoid repeatedly generating the same alert.
                cur.execute("""
                    UPDATE temperature_state
                    SET above_since=NULL WHERE device_id=?
                """, (device_id,))

    else:
        cur.execute("""
            INSERT OR REPLACE INTO temperature_state
            (device_id, above_since) VALUES (?, NULL)
        """, (device_id,))

    conn.commit()
    conn.close()
