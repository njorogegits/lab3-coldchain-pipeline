import argparse, json, random, time, uuid
from datetime import datetime, timezone, timedelta
from kafka import KafkaProducer

EAT = timezone(timedelta(hours=3))
DEVICES = [("CR-M118", "Nakuru"), ("CR-N032", "Nairobi"), ("CR-E007", "Eldoret")]

ap = argparse.ArgumentParser()
ap.add_argument("--scenario", choices=["normal", "spike", "breach", "disorder"], default="normal")
ap.add_argument("--interval", type=float, default=30, help="seconds between readings")
ap.add_argument("--window", type=int, default=300, help="window length in seconds")
ap.add_argument("--duration", type=int, default=900, help="run time in seconds")
args = ap.parse_args()

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode(),
    key_serializer=lambda k: k.encode(),
)

def now_iso():
    return datetime.now(EAT).isoformat(timespec="milliseconds")

def make_event(device, branch, temp):
    return {
        "event_id": str(uuid.uuid4()),
        "device_id": device,
        "branch": branch,
        "event_time": now_iso(),   # when the reading happened
        "temp_c": temp,
    }

def send(event, label=""):
    event = dict(event, sent_time=now_iso())   # when we actually sent it
    producer.send("cold_chain", key=event["device_id"], value=event)
    print(f'{event["sent_time"]}  {event["device_id"]}  {event["temp_c"]:>5}  '
          f'event_time={event["event_time"]}  {label}')

pending = []   # delayed events: (release_at, event, label)
done = {"swap": False, "late": False, "toolate": False, "spike": False}
start = time.time()

def release_due():
    now = time.time()
    for item in [p for p in pending if p[0] <= now]:
        pending.remove(item)
        send(item[1], item[2])

while time.time() - start < args.duration:
    now = time.time()
    phase = now % args.window          # position inside the current window
    for device, branch in DEVICES:
        temp = round(random.uniform(3.0, 6.0), 1)
        if device == "CR-M118":
            if args.scenario == "breach":
                temp = round(random.uniform(8.5, 10.5), 1)
            if args.scenario == "spike" and not done["spike"] and phase > args.window * 0.5:
                temp = 11.0
                done["spike"] = True
        event = make_event(device, branch, temp)

        delay, label = 0, ""
        if args.scenario == "disorder" and device == "CR-M118":
            if phase >= args.window - 60 and not done["toolate"]:
                delay, label = 180, "<< TOO LATE (180s)"
                done["toolate"] = True
            elif phase > args.window * 0.5 and not done["late"]:
                delay, label = 45, "<< LATE (45s)"
                done["late"] = True
            elif phase > 60 and not done["swap"]:
                delay, label = args.interval * 1.5, "<< OUT OF ORDER"
                done["swap"] = True

        if delay:
            pending.append((now + delay, event, label))
            print(f'   held back {event["device_id"]} reading for {delay:.0f}s {label}')
        else:
            send(event)
    release_due()
    time.sleep(args.interval)

while pending:               # send any delayed events still waiting
    release_due()
    time.sleep(1)

producer.flush()
print("Done.")
