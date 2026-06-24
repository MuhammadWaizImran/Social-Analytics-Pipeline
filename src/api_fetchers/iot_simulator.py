import random
import json
from datetime import datetime


def fetch_iot_data():
    record = {
        "source": "iot",
        "timestamp": datetime.utcnow().isoformat(),
        "device_id": f"sensor_{random.randint(1, 10)}",
        "temperature": round(random.uniform(20, 40), 2),
        "humidity": round(random.uniform(30, 90), 2),
        "motion_detected": random.choice([True, False]),
        "battery_level": round(random.uniform(10, 100), 2)
    }
    return record


if __name__ == "__main__":
    result = fetch_iot_data()
    print(json.dumps(result, indent=2))
