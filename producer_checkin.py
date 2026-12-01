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

# 07:00 UTC = 08:00 in Algiers (UTC+1)
base = datetime.now(timezone.utc).replace(hour=7, minute=0, second=0, microsecond=0)

events = [
    ("S101", "Computer Science", 5, 0),    # 08:05:00 on time
    ("S204", "Mathematics", 12, 0),        # 08:12:00 on time
    ("S305", "Physics", 15, 0),            # 08:15:00 exactly: not late
    ("S411", "Computer Science", 16, 0),   # 08:16:00 LATE
    ("S512", "Physics", 30, 0),            # 08:30:00 LATE
    ("S620", "Mathematics", 20, 0),        # 08:20:00 LATE, sent last (out of order)
]

try:
    for i, (student, dept, minutes, seconds) in enumerate(events, 1):
        event = {
            "eventId": i,
            "studentId": student,
            "eventType": "check-in",
            "department": dept,
            "eventTime": (base + timedelta(minutes=minutes, seconds=seconds)).isoformat()
        }
        producer.send(TOPIC, value=event)
        producer.flush()
        print("Sent:", event)
        time.sleep(1)
finally:
    producer.close()
