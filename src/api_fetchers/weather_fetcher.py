import requests
import os
from dotenv import load_dotenv
import json
from datetime import datetime

load_dotenv()

API_KEY = os.getenv("WEATHER_API_KEY")
CITY = "Karachi"


def fetch_weather():
    url = f"https://api.openweathermap.org/data/2.5/weather?q={CITY}&appid={API_KEY}&units=metric"
    response = requests.get(url)
    data = response.json()

    record = {
        "source": "weather",
        "timestamp": datetime.utcnow().isoformat(),
        "city": data["name"],
        "temperature": data["main"]["temp"],
        "humidity": data["main"]["humidity"],
        "weather_condition": data["weather"][0]["main"],
        "wind_speed": data["wind"]["speed"]
    }
    return record


if __name__ == "__main__":
    result = fetch_weather()
    print(json.dumps(result, indent=2))
