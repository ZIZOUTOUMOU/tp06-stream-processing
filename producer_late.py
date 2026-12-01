import json
import time
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer

TOPIC = "campus-events"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all"
)

base = datetime.now(timezone.utc).replace(microsecond=0)

def send(event_id, student, event_type, dept, offset_seconds):
    event = {
        "eventId": event_id,
        "studentId": student,
        "eventType": event_type,
        "department": dept,
        "eventTime": (base + timedelta(seconds=offset_seconds)).isoformat()
    }
    producer.send(TOPIC, value=event)
    producer.flush()
    print("Sent:", event)

# Part 1: the original 7 events from the lab
events = [
    ("S101", "check-in", "Computer Science", 2),
    ("S204", "check-in", "Mathematics", 8),
    ("S101", "open-course", "Computer Science", 15),
    ("S305", "check-in", "Physics", 22),
    ("S411", "check-in", "Computer Science", 35),
    ("S204", "check-in", "Mathematics", 48),
    ("S512", "check-in", "Physics", 12),   # out of order
]
for i, (student, etype, dept, sec) in enumerate(events, 1):
    send(i, student, etype, dept, sec)
    time.sleep(1)
# Part 2: push event time forward by 2.5 minutes
time.sleep(5)
send(8, "S600", "check-in", "Mathematics", 150)

# Part 3: late event, 120 seconds behind the newest one
time.sleep(20)
send(9, "S700", "check-in", "Chemistry", 30)
producer.close()