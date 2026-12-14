from kafka import KafkaProducer
import json

p = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode(),
    key_serializer=lambda k: k.encode(),
)

event = {
    "device_id": "CR-M118",
    "branch": "Nakuru",
    "event_time": "2026-12-14T18:00:05+03:00",
    "temp_c": 9.4,
}

# Keyed by device_id so each cold room's events stay in order
p.send('cold_chain', key=event["device_id"], value=event)
p.flush()
print("Sent:", event)
