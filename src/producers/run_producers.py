import sys
import os
import json
import time
from kafka import KafkaProducer

# Add api_fetchers to path
sys.path.append(os.path.join(os.path.dirname(__file__), "..", "api_fetchers"))

from weather_fetcher import fetch_weather
from iot_simulator import fetch_iot_data
from traffic_fetcher import fetch_traffic
from news_fetcher import fetch_news
from stocks_fetcher import fetch_stocks

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)


def produce_all():
    try:
        weather = fetch_weather()
        producer.send("weather", value=weather)
        print(f"[OK] weather -> {weather}")
    except Exception as e:
        print(f"[ERROR] weather: {e}")

    try:
        iot = fetch_iot_data()
        producer.send("iot", value=iot)
        print(f"[OK] iot -> {iot}")
    except Exception as e:
        print(f"[ERROR] iot: {e}")

    try:
        traffic = fetch_traffic()
        producer.send("traffic", value=traffic)
        print(f"[OK] traffic -> {traffic}")
    except Exception as e:
        print(f"[ERROR] traffic: {e}")

    try:
        news_list = fetch_news()
        for n in news_list:
            producer.send("news", value=n)
        print(f"[OK] news -> {len(news_list)} articles sent")
    except Exception as e:
        print(f"[ERROR] news: {e}")

    try:
        stocks = fetch_stocks()
        producer.send("stocks", value=stocks)
        print(f"[OK] stocks -> {stocks}")
    except Exception as e:
        print(f"[ERROR] stocks: {e}")

    producer.flush()


if __name__ == "__main__":
    # Run continuously, producing fresh data every 60 seconds
    while True:
        print(f"\n--- Producing at {time.strftime('%H:%M:%S')} ---")
        produce_all()
        time.sleep(60)
