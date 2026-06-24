import requests
import os
from dotenv import load_dotenv
import json
from datetime import datetime

load_dotenv()
API_KEY = os.getenv("ALPHAVANTAGE_API_KEY")


def fetch_stocks():
    symbol = "AAPL"
    url = (
        f"https://www.alphavantage.co/query?function=GLOBAL_QUOTE"
        f"&symbol={symbol}&apikey={API_KEY}"
    )
    response = requests.get(url)
    data = response.json()

    quote = data.get("Global Quote", {})
    record = {
        "source": "stocks",
        "timestamp": datetime.utcnow().isoformat(),
        "symbol": quote.get("01. symbol"),
        "price": quote.get("05. price"),
        "change_percent": quote.get("10. change percent")
    }
    return record


if __name__ == "__main__":
    result = fetch_stocks()
    print(json.dumps(result, indent=2))
