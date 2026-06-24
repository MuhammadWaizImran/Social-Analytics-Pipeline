import requests
import os
from dotenv import load_dotenv
import json
from datetime import datetime

load_dotenv()
API_KEY = os.getenv("TOMTOM_API_KEY")


def fetch_traffic():
    # Karachi coordinates
    lat, lon = 24.8607, 67.0011
    url = (
        f"https://api.tomtom.com/traffic/services/4/flowSegmentData/"
        f"absolute/10/json?point={lat},{lon}&key={API_KEY}"
    )
    response = requests.get(url)
    data = response.json()

    flow = data.get("flowSegmentData", {})
    record = {
        "source": "traffic",
        "timestamp": datetime.utcnow().isoformat(),
        "current_speed": flow.get("currentSpeed"),
        "free_flow_speed": flow.get("freeFlowSpeed"),
        "confidence": flow.get("confidence"),
        "road_closure": flow.get("roadClosure", False)
    }
    return record


if __name__ == "__main__":
    result = fetch_traffic()
    print(json.dumps(result, indent=2))
