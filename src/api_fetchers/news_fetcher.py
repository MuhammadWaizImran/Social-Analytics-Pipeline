import requests
import os
from dotenv import load_dotenv
import json
from datetime import datetime

load_dotenv()
API_KEY = os.getenv("NEWS_API_KEY")


def fetch_news():
    url = f"https://newsapi.org/v2/top-headlines?country=us&apiKey={API_KEY}"
    response = requests.get(url)
    data = response.json()

    articles = data.get("articles", [])[:5]
    records = []
    for article in articles:
        records.append({
            "source": "news",
            "timestamp": datetime.utcnow().isoformat(),
            "title": article.get("title"),
            "source_name": article.get("source", {}).get("name"),
            "published_at": article.get("publishedAt"),
            "url": article.get("url")
        })
    return records


if __name__ == "__main__":
    result = fetch_news()
    print(json.dumps(result, indent=2))
