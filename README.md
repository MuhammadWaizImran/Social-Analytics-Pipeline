# Social Media & Multi-Source Analytics Pipeline — Complete Step-by-Step Guide

![Architecture Diagram](docs/architecture-diagram.png)

## Repo Structure

```
.
├── src/
│   ├── api_fetchers/        # Phase 2 — individual API fetcher scripts (weather, iot, traffic, news, stocks)
│   └── producers/           # Phase 3 — Kafka producer that sends all 5 sources into topics
├── flink-jobs/
│   ├── weather_stream_job.py        # Phase 4 — print-sink test job (windowing/aggregation check)
│   ├── all_sources_to_rds_job.py    # Phase 5 — production job, all 5 sources → RDS directly
│   └── lib/                         # Flink JAR dependencies (download via lib/.gitkeep.md instructions)
├── social_analytics_dbt/
│   ├── models/
│   │   ├── sources.yml
│   │   ├── staging/          # stg_weather.sql, stg_iot.sql, schema.yml
│   │   └── marts/            # daily_environment_summary.sql
│   ├── dbt_project.yml
│   └── profiles.yml.example
├── dags/
│   └── social_pipeline_dag.py   # Phase 10 — Airflow DAG, orchestrates everything every 10 min
├── docs/
│   ├── architecture-diagram.png
│   ├── rds_schema.sql        # Phase 5 — RDS table creation script
│   └── snowflake_setup.sql   # Phase 8 — Snowflake warehouse/db/stage/load script
├── docker-compose.yml         # Kafka, Zookeeper, Kafka UI, Flink (JobManager + TaskManager)
├── requirements.txt
├── .env.example
└── .gitignore
```

> **Note:** This README *is* the full step-by-step build guide — there is no separate documentation file. Follow it phase by phase against the files in this repo.

## Project ka Overview (Pehle yeh samajh lo)

Bhai, yeh project tumhare IoT project se thoda bigger hai kyunki isme **real-time streaming** (Kafka + Flink) involved hai. Lekin tension mat lo — hum isko bhi same tareeke se todenge: **chote chote phases**, har phase mein **exact commands**, aur har step ke baad **"yeh kaam ho gaya to yeh dikhna chahiye"** wala check.

### Architecture mein kya ho raha hai (Plain Urdu mein)

1. **5 APIs se data aata hai** — Weather, IoT Sensors, Traffic, News, Currency/Stock
2. **Kafka** — yeh ek "post office" hai jo har API ka data apne apne "topic" (jaise alag dabbe) mein daal deta hai
3. **Flink** — yeh data ko real-time mein process karta hai (enrich, window, aggregate karta hai)
4. **RDS (PostgreSQL)** — processed data yahan store hota hai operational use ke liye
5. **DMS + Glue ETL** — RDS se data nikal kar S3 tak transform karke le jaata hai
6. **S3 Raw Bucket** — raw aur transformed data yahan land hota hai (data lake)
7. **Glue Crawler** — S3 ke data ko "scan" karta hai aur ek catalog (table schema) bana deta hai
8. **Athena** — S3 ke data ko SQL se query karne deta hai (bina kisi database ke)
9. **dbt** — Athena/Snowflake ke data ko clean, transform aur "models" mein convert karta hai
10. **Snowflake** — final clean data ka warehouse, jahan se reporting hoti hai
11-13. **Power BI, Tableau, Looker Studio** — teen alag visualization tools, final dashboards

**Airflow** — yeh sab kuch automate karta hai, har 10 minute mein pura pipeline chalata hai.

### Hum kis order mein banayenge (Important!)

Diagram left-to-right hai lekin hum **right-to-left** approach use karenge kyunki:
- Pehle simple static pieces banao (S3, Glue, Athena) jo tum already IoT project se jaante ho
- Phir Kafka + Flink (streaming part) — yeh sabse naya hai
- Phir RDS + DMS
- Phir dbt + Snowflake
- Phir BI tools
- Sabse aakhir mein Airflow se sab kuch jodo

Yeh order isliye taaki tum har naye tool ko alag-alag seekho, aur jab Airflow tak pohncho to sab pieces ready hon.

---

## PROJECT KO 9 PHASES MEIN TOR DIYA HAI

| Phase | Kya Banayenge | Naya Tool/Concept | Time Estimate |
|-------|----------------|-------------------|----------------|
| Phase 0 | AWS Account Setup + Local Environment | AWS CLI, IAM, Free Tier | 1 day |
| Phase 1 | S3 Bucket + Folder Structure | S3 (tum jaante ho) | 0.5 day |
| Phase 2 | 5 APIs se Data Fetch karna (Local Python) | requests, APIs | 1 day |
| Phase 3 | Kafka Setup + Topics + Producers | Apache Kafka | 2 days |
| Phase 4 | Apache Flink — Stream Processing | Apache Flink | 3 days |
| Phase 5 | RDS PostgreSQL Setup | RDS (similar to IoT project) | 1 day |
| Phase 6 | DMS + Glue ETL (RDS → S3) | AWS DMS, Glue ETL Jobs | 2 days |
| Phase 7 | Glue Crawler + Athena | Glue Crawler, Athena | 1 day |
| Phase 8 | dbt + Snowflake | dbt, Snowflake | 2 days |
| Phase 9 | Power BI + Tableau + Looker Studio | BI Tools | 2 days |
| Phase 10 | Airflow Orchestration (Everything together) | Apache Airflow | 2 days |

**Total: ~2.5 to 3 weeks** agar har din 2-3 ghante doge. Koi rush nahi — ek phase complete karo, test karo, phir aage badho.

---

# PHASE 0: AWS Account + Local Environment Setup

Yeh tumne IoT project mein already kiya hoga, lekin agar fresh start kar rahe ho to:

### Step 0.1 — AWS Account Banao (agar nahi hai)

1. https://aws.amazon.com/free pe jao
2. "Create an AWS Account" pe click karo
3. Email, password, account name dalo
4. Credit/debit card add karo (Free Tier ke liye verification chahiye, charge nahi hoga agar Free Tier limits mein raho)
5. Phone verification complete karo
6. Support plan mein "Basic Plan - Free" select karo

**Check:** AWS Console (https://console.aws.amazon.com) khulna chahiye aur dashboard dikhna chahiye.

### Step 0.2 — IAM User Banao (Root account use nahi karna)

1. AWS Console mein "IAM" search karo
2. Left sidebar mein "Users" → "Create user"
3. Username: `data-pipeline-admin`
4. "Provide user access to AWS Management Console" tick karo
5. Permissions: "Attach policies directly" → `AdministratorAccess` select karo (learning ke liye theek hai, production mein restrict karenge)
6. User create ho jaye to "Security credentials" tab mein jao
7. "Create access key" → "Command Line Interface (CLI)" select karo
8. Access Key ID aur Secret Access Key copy karke kisi safe jagah save kar lo (yeh dobara nahi dikhega)

**Check:** Tumhare paas Access Key ID + Secret Access Key dono honi chahiye, ek text file mein save kar lo.

### Step 0.3 — AWS CLI Install Karo (Local Machine pe)

Agar Windows hai:
```
# PowerShell mein
winget install -e --id Amazon.AWSCLI
```

Agar Mac/Linux hai:
```bash
curl "https://awscli.amazonaws.com/AWSCLIV2.pkg" -o "AWSCLIV2.pkg"
sudo installer -pkg AWSCLIV2.pkg -target /
```

Configure karo:
```bash
aws configure
```
Yeh poochega:
- AWS Access Key ID: [paste karo]
- AWS Secret Access Key: [paste karo]
- Default region: `us-east-1` (ya jo bhi region IoT project mein use kiya tha — same use karo)
- Default output format: `json`

**Check:**
```bash
aws sts get-caller-identity
```
Yeh tumhara Account ID, User ARN return karna chahiye. Agar error aaye to access keys dobara check karo.

### Step 0.4 — Python Environment Setup

```bash
python3 --version
```
Python 3.9+ hona chahiye.

Project folder banao:
```bash
mkdir social-media-analytics-pipeline
cd social-media-analytics-pipeline
python3 -m venv venv
```

Activate karo:
```bash
# Mac/Linux
source venv/bin/activate

# Windows
venv\Scripts\activate
```

**Check:** Terminal prompt ke shuru mein `(venv)` dikhna chahiye.

### Step 0.5 — Docker Install Karo (Kafka aur Flink ke liye zaroori)

Yeh naya tool hai jo IoT project mein nahi use kiya tha. Docker se hum Kafka aur Flink ko apne laptop pe "containers" mein chalayenge — bina manually install kiye.

1. https://www.docker.com/products/docker-desktop/ se Docker Desktop download karo
2. Install karo, restart karo
3. Docker Desktop app open karo (background mein chalna chahiye)

**Check:**
```bash
docker --version
docker compose version
```
Dono commands version number return karni chahiye.

---

*(Guide continues in Phase 1...)*
# PHASE 1: S3 Bucket + Folder Structure Banayo

Yeh tumhe IoT project se familiar hoga. S3 humara "data lake" hai jahan raw aur processed data store hoga.

### Step 1.1 — S3 Bucket Create Karo

```bash
aws s3 mb s3://YOUR-NAME-social-analytics-pipeline --region us-east-1
```

(`YOUR-NAME` ko apne naam/unique identifier se replace karo, jaise `waizimran-social-analytics-pipeline`, kyunki S3 bucket names globally unique hote hain)

### Step 1.2 — Folder Structure Banayo

S3 mein folders nahi hote, lekin hum "prefixes" use karke folder jaisa structure bana sakte hain:

```bash
BUCKET=s3://YOUR-NAME-social-analytics-pipeline

aws s3api put-object --bucket YOUR-NAME-social-analytics-pipeline --key raw/weather/
aws s3api put-object --bucket YOUR-NAME-social-analytics-pipeline --key raw/iot/
aws s3api put-object --bucket YOUR-NAME-social-analytics-pipeline --key raw/traffic/
aws s3api put-object --bucket YOUR-NAME-social-analytics-pipeline --key raw/news/
aws s3api put-object --bucket YOUR-NAME-social-analytics-pipeline --key raw/stocks/
aws s3api put-object --bucket YOUR-NAME-social-analytics-pipeline --key processed/
aws s3api put-object --bucket YOUR-NAME-social-analytics-pipeline --key dbt-models/
aws s3api put-object --bucket YOUR-NAME-social-analytics-pipeline --key athena-results/
```

**Check:**
```bash
aws s3 ls s3://YOUR-NAME-social-analytics-pipeline/
```
Tumhe `raw/`, `processed/`, `dbt-models/`, `athena-results/` folders dikhne chahiye.

---

# PHASE 2: 5 APIs Se Data Fetch Karna (Local Testing)

Pehle hum **local Python scripts** se test karenge ke har API se data sahi aa raha hai. Yeh "dry run" hai — Kafka mein daalne se pehle.

### Step 2.1 — API Keys Hasil Karo

Har API ke liye free account/key chahiye:

1. **Weather API** — https://openweathermap.org/api se free account banao, API key milegi
2. **IoT Sensors API** — agar tumhare paas real IoT device nahi hai, hum ek **simulator** banayenge (Python script jo random sensor data generate karega — temperature, humidity, motion etc.)
3. **Traffic API** — https://developer.tomtom.com (TomTom free tier) ya https://www.mapquestapi.com — free key milti hai
4. **News API** — https://newsapi.org se free account, API key milegi
5. **Currency/Stock API** — https://www.alphavantage.co (Alpha Vantage) free API key, ya https://exchangerate.host (no key needed)

Sab API keys ek `.env` file mein save karo (yeh file kabhi GitHub pe push nahi karna):

```bash
touch .env
```

`.env` file mein:
```
WEATHER_API_KEY=your_openweathermap_key
NEWS_API_KEY=your_newsapi_key
TOMTOM_API_KEY=your_tomtom_key
ALPHAVANTAGE_API_KEY=your_alphavantage_key
AWS_REGION=us-east-1
S3_BUCKET=YOUR-NAME-social-analytics-pipeline
```

`.gitignore` file banao (taaki secrets GitHub pe na jayein):
```bash
echo "venv/
.env
__pycache__/
*.pyc" > .gitignore
```

### Step 2.2 — Required Python Packages Install Karo

```bash
pip install requests python-dotenv kafka-python boto3 pandas
```

### Step 2.3 — Har API Ke Liye Test Script Banao

Folder banao:
```bash
mkdir -p src/api_fetchers
cd src/api_fetchers
```

**Weather fetcher** — `weather_fetcher.py`:
```python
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
```

Run karo:
```bash
python weather_fetcher.py
```

**Check:** JSON output dikhna chahiye temperature, humidity etc. ke saath. Agar error aaye, API key check karo.

**IoT Sensor simulator** — `iot_simulator.py`:
```python
import random
import json
from datetime import datetime

def fetch_iot_data():
    record = {
        "source": "iot",
        "timestamp": datetime.utcnow().isoformat(),
        "device_id": f"sensor_{random.randint(1,10)}",
        "temperature": round(random.uniform(20, 40), 2),
        "humidity": round(random.uniform(30, 90), 2),
        "motion_detected": random.choice([True, False]),
        "battery_level": round(random.uniform(10, 100), 2)
    }
    return record

if __name__ == "__main__":
    result = fetch_iot_data()
    print(json.dumps(result, indent=2))
```

**Traffic fetcher** — `traffic_fetcher.py`:
```python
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
    url = f"https://api.tomtom.com/traffic/services/4/flowSegmentData/absolute/10/json?point={lat},{lon}&key={API_KEY}"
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
```

**News fetcher** — `news_fetcher.py`:
```python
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
```

**Stocks fetcher** — `stocks_fetcher.py`:
```python
import requests
import os
from dotenv import load_dotenv
import json
from datetime import datetime

load_dotenv()
API_KEY = os.getenv("ALPHAVANTAGE_API_KEY")

def fetch_stocks():
    symbol = "AAPL"
    url = f"https://www.alphavantage.co/query?function=GLOBAL_QUOTE&symbol={symbol}&apikey={API_KEY}"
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
```

### Step 2.4 — Sab Scripts Test Karo

```bash
python weather_fetcher.py
python iot_simulator.py
python traffic_fetcher.py
python news_fetcher.py
python stocks_fetcher.py
```

**Check:** Har script ka JSON output milna chahiye bina kisi error ke. Agar koi API fail ho (rate limit, invalid key), us API ko Step 2.1 mein dobara check karo.

> **Yahan tak humne kya kiya?** Hum confirm kar liya ke saare 5 data sources se data successfully fetch ho raha hai. Ab agle phase mein hum yeh data Kafka mein bhejna shuru karenge.
# PHASE 3: Apache Kafka Setup + Topics + Producers

## Pehle Samjho: Kafka kya hai?

Socho Kafka ek **bohat bara post office** hai. Har "letter" (data record) ek "topic" (jaise alag mailbox) mein jaata hai. Hamare paas 5 topics hain: `weather`, `iot`, `traffic`, `news`, `stocks`.

- **Producer** = jo data Kafka mein bhejta hai (hamari Python scripts)
- **Topic** = jahan data store hota hai (mailbox)
- **Consumer** = jo data Kafka se uthata hai (Flink yeh karega Phase 4 mein)

### Step 3.1 — Kafka Ko Docker Se Chalao (Local Setup)

Project root mein `docker-compose.yml` banayo:

```yaml
version: '3.8'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    container_name: zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
      - "29092:29092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    depends_on:
      - kafka
    ports:
      - "8080:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:29092
      KAFKA_CLUSTERS_0_ZOOKEEPER: zookeeper:2181
```

> **Note:** `kafka-ui` ek bonus tool hai jisse tum browser mein topics aur messages dekh sakte ho — bohat helpful debugging ke liye.

### Step 3.2 — Kafka Start Karo

```bash
docker compose up -d
```

**Check:**
```bash
docker ps
```
Tumhe 3 containers chalte dikhne chahiye: `zookeeper`, `kafka`, `kafka-ui`.

Browser mein https://localhost:8080 kholo — Kafka UI dashboard dikhna chahiye, "local" cluster connected.

### Step 3.3 — 5 Topics Banayo

```bash
docker exec -it kafka kafka-topics --create --topic weather --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec -it kafka kafka-topics --create --topic iot --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec -it kafka kafka-topics --create --topic traffic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec -it kafka kafka-topics --create --topic news --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec -it kafka kafka-topics --create --topic stocks --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

**Check:**
```bash
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```
Output mein 5 topics dikhne chahiye: `weather`, `iot`, `traffic`, `news`, `stocks`.

Kafka UI (https://localhost:8080) mein "Topics" tab mein bhi yeh 5 topics dikhne chahiye.

### Step 3.4 — Producer Script Banao (Har API → Kafka)

Ab hum Phase 2 ki fetcher functions ko Kafka producer ke saath jodenge. Naya file banao: `src/producers/run_producers.py`

```python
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
    # Run once, or loop every 60 seconds for continuous testing
    while True:
        print(f"\n--- Producing at {time.strftime('%H:%M:%S')} ---")
        produce_all()
        time.sleep(60)
```

### Step 3.5 — Producer Chalao

```bash
cd src/producers
python run_producers.py
```

**Check:**
1. Terminal mein `[OK]` messages dikhne chahiye har source ke liye
2. Kafka UI (https://localhost:8080) → Topics → `weather` click karo → "Messages" tab → tumhe JSON messages dikhne chahiye
3. Har topic (`iot`, `traffic`, `news`, `stocks`) mein bhi same check karo

Agar yeh dikh jaye, **Phase 3 complete hai!** Ctrl+C se script ko rok do (Flink test ke time dobara chalayenge).

> **Yahan tak humne kya kiya?** 5 APIs se data fetch ho ke ab Kafka ke 5 topics mein real-time land ho raha hai. Ab Phase 4 mein hum Flink se yeh data process karenge.
# PHASE 4: Apache Flink — Stream Processing

## Pehle Samjho: Flink kya karta hai?

Flink Kafka se data **uthata** hai (consumer), usko **process** karta hai (clean, enrich, aggregate), aur phir **seedha RDS mein bhejta** hai.

> **Important Clarification:** Diagram mein dekho — Flink ke baad **direct sirf RDS** hai (box 4). S3 yahan involve nahi hota. S3 mein data baad mein aayega — Phase 6 mein, jab DMS/Glue ETL, RDS se data nikal kar S3 tak le jayega. Is phase mein hum **sirf RDS sink** banayenge, S3 ka naam tak nahi lenge.

Diagram mein 4 kaam likhe hain:
- **Enrichment** = data mein extra info add karna (jaise timestamp se "hour of day" nikalna, ya temperature ko category mein convert karna)
- **Windowing** = time-based groups banana (e.g., "har 1 minute ka data")
- **Aggregation** = average, count, sum nikalna
- **Stream Processing** = continuous, real-time processing (batch nahi)

Hum **PyFlink** (Flink ka Python API) use karenge kyunki tum Python se comfortable ho.

### Step 4.1 — Flink Ko Docker Compose Mein Add Karo

`docker-compose.yml` mein yeh services add karo (existing Kafka services ke neeche):

```yaml
  jobmanager:
    image: flink:1.18-scala_2.12
    container_name: jobmanager
    ports:
      - "8081:8081"
    command: jobmanager
    environment:
      - JOB_MANAGER_RPC_ADDRESS=jobmanager
    volumes:
      - ./flink-jobs:/opt/flink/jobs

  taskmanager:
    image: flink:1.18-scala_2.12
    container_name: taskmanager
    depends_on:
      - jobmanager
    command: taskmanager
    environment:
      - JOB_MANAGER_RPC_ADDRESS=jobmanager
      - TASK_MANAGER_NUMBER_OF_TASK_SLOTS=2
    volumes:
      - ./flink-jobs:/opt/flink/jobs
```

Restart karo:
```bash
docker compose up -d
```

**Check:** Browser mein https://localhost:8081 kholo — Flink Dashboard dikhna chahiye (Job Manager, Task Managers: 1, Task Slots: 2).

### Step 4.2 — PyFlink Local Install (Development/Testing Ke Liye)

```bash
pip install apache-flink==1.18.0
```

> **Note:** Yeh sirf local development/testing ke liye hai. Production job Docker container ke andar chalega.

### Step 4.3 — Flink Job Folder Banao

```bash
mkdir -p flink-jobs
cd flink-jobs
```

Kafka connector JAR download karo (Flink ko Kafka se baat karne ke liye zaroori hai):

```bash
mkdir -p lib
curl -o lib/flink-sql-connector-kafka-3.0.2-1.18.jar \
  https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.0.2-1.18/flink-sql-connector-kafka-3.0.2-1.18.jar
```

RDS mein likhne ke liye JDBC connector JARs bhi abhi hi download kar lo (kyunki Flink ka final destination RDS hai, S3 nahi):

```bash
curl -o lib/flink-connector-jdbc-3.1.2-1.18.jar \
  https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.1.2-1.18/flink-connector-jdbc-3.1.2-1.18.jar

curl -o lib/postgresql-42.7.1.jar \
  https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.1/postgresql-42.7.1.jar
```

### Step 4.4 — Sabse Pehla Flink Job: Weather Stream Process Karna (Print Sink Se Test)

Hum start mein **ek hi source (weather)** ke saath Flink test karenge, aur output ko sirf terminal mein print karenge (`print` connector) — taaki RDS connect karne se pehle confirm ho jaye ke windowing/aggregation sahi kaam kar rahi hai.

`flink-jobs/weather_stream_job.py`:

```python
from pyflink.table import EnvironmentSettings, TableEnvironment

# Step 1: Environment setup (streaming mode)
env_settings = EnvironmentSettings.in_streaming_mode()
table_env = TableEnvironment.create(env_settings)

# Step 2: Add Kafka connector JAR
table_env.get_config().set(
    "pipeline.jars",
    "file:///opt/flink/jobs/lib/flink-sql-connector-kafka-3.0.2-1.18.jar"
)

# Step 3: Source table - reads from Kafka 'weather' topic
table_env.execute_sql("""
    CREATE TABLE weather_source (
        source STRING,
        `timestamp` STRING,
        city STRING,
        temperature DOUBLE,
        humidity INT,
        weather_condition STRING,
        wind_speed DOUBLE,
        proc_time AS PROCTIME()
    ) WITH (
        'connector' = 'kafka',
        'topic' = 'weather',
        'properties.bootstrap.servers' = 'kafka:29092',
        'properties.group.id' = 'flink-weather-group',
        'scan.startup.mode' = 'earliest-offset',
        'format' = 'json',
        'json.ignore-parse-errors' = 'true'
    )
""")

# Step 4: Sink table - writes results to a print sink (just for this initial test)
# Agle step mein hum yeh print sink ko RDS (JDBC) sink se replace karenge
table_env.execute_sql("""
    CREATE TABLE weather_sink (
        window_start TIMESTAMP(3),
        window_end TIMESTAMP(3),
        city STRING,
        avg_temperature DOUBLE,
        avg_humidity DOUBLE,
        record_count BIGINT
    ) WITH (
        'connector' = 'print'
    )
""")

# Step 5: ENRICHMENT + WINDOWING + AGGREGATION
# Aggregate weather data into 1-minute tumbling windows, grouped by city
table_env.execute_sql("""
    INSERT INTO weather_sink
    SELECT
        window_start,
        window_end,
        city,
        AVG(temperature) AS avg_temperature,
        AVG(CAST(humidity AS DOUBLE)) AS avg_humidity,
        COUNT(*) AS record_count
    FROM TABLE(
        TUMBLE(TABLE weather_source, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE)
    )
    GROUP BY window_start, window_end, city
""").wait()
```

### Step 4.5 — Job Ko Flink Cluster Mein Submit Karo

Pehle producer dobara start karo (continuous data ke liye) — naya terminal mein:
```bash
cd src/producers
python run_producers.py
```

Doosre terminal mein, Flink job submit karo:
```bash
docker exec -it jobmanager ./bin/flink run -py /opt/flink/jobs/weather_stream_job.py
```

**Check:**
1. https://localhost:8081 (Flink Dashboard) → "Running Jobs" mein job dikhna chahiye
2. Job ke logs dekho:
```bash
docker logs -f taskmanager
```
3. Har 1 minute baad, terminal mein aggregated output dikhna chahiye jaisa:
```
+I[2026-06-15T10:30:00, 2026-06-15T10:31:00, Karachi, 32.5, 65.0, 1]
```

Yeh matlab Flink ne 1-minute ka window banaya, Karachi ka average temperature/humidity calculate kiya, aur 1 record process hua.

> **Agar koi error aaye:** Logs mein dekho `docker logs jobmanager`. Common issues: Kafka connector JAR path galat, ya topic mein data nahi (producer chalao pehle).

Print sink se confirm ho gaya ke windowing/aggregation sahi chal rahi hai. Ab job ko Ctrl+C se rok do — agle step mein hum isi logic ko **RDS sink** ke saath production job banayenge.

> **Yahan tak humne kya kiya?** Confirm ho gaya ke Flink, Kafka se data utha kar sahi tareeke se window aur aggregate kar raha hai. RDS connection abhi tak nahi banaya — woh Phase 5 mein, jab RDS create ho jayega, tab is job ko update karenge. Phase 5 complete karne ke baad wapas yahan aakar Step 5.4 follow karna.

---

# PHASE 5: RDS (PostgreSQL) Setup + Flink → RDS Connect Karna

Yeh bilkul tumhare IoT project jaisa hai — RDS instance launch karna. Yahan RDS Flink ka **direct destination** hai (diagram ke hisaab se) — saara processed/aggregated data yahan land hoga.

### Step 5.1 — Security Group Banao

```bash
aws ec2 create-security-group \
  --group-name social-pipeline-rds-sg \
  --description "Security group for RDS PostgreSQL"
```

Output se `GroupId` copy karo, phir apna IP allow karo (port 5432 PostgreSQL ka default port hai):

```bash
aws ec2 authorize-security-group-ingress \
  --group-id sg-xxxxxxxx \
  --protocol tcp \
  --port 5432 \
  --cidr YOUR_IP/32
```

Apna IP nikalne ke liye: https://whatismyipaddress.com

> **Note:** Flink Docker container ke andar chalta hai, isliye RDS ko Docker se bhi accessible hona chahiye. Agar Docker localhost pe hai (jaisa hum kar rahe hain), tumhara local public IP hi kaafi hai. Agar Flink future mein AWS pe (EMR/EC2) chale, tab us instance ka security group bhi RDS mein allow karna hoga.

### Step 5.2 — RDS PostgreSQL Instance Banao

```bash
aws rds create-db-instance \
  --db-instance-identifier social-pipeline-db \
  --db-instance-class db.t3.micro \
  --engine postgres \
  --engine-version 15.4 \
  --master-username postgres \
  --master-user-password "YourStrongPassword123!" \
  --allocated-storage 20 \
  --vpc-security-group-ids sg-xxxxxxxx \
  --publicly-accessible \
  --backup-retention-period 1
```

> **Note:** `db.t3.micro` aur 20GB Free Tier mein aata hai. Password yaad rakho, `.env` mein bhi save karo.

Instance available hone mein 5-10 minutes lagte hain.

**Check:**
```bash
aws rds describe-db-instances --db-instance-identifier social-pipeline-db --query "DBInstances[0].DBInstanceStatus"
```
Status `"available"` aana chahiye. Endpoint nikalo:
```bash
aws rds describe-db-instances --db-instance-identifier social-pipeline-db --query "DBInstances[0].Endpoint.Address"
```

`.env` mein add karo:
```
RDS_HOST=social-pipeline-db.xxxxxxxxxx.us-east-1.rds.amazonaws.com
RDS_PORT=5432
RDS_DB=postgres
RDS_USER=postgres
RDS_PASSWORD=YourStrongPassword123!
```

### Step 5.3 — Connect Karo Aur Tables Banayo

```bash
pip install psycopg2-binary
```

`psql` se connect karo (ya pgAdmin/DBeaver GUI use kar sakte ho):
```bash
psql -h YOUR_RDS_ENDPOINT -U postgres -d postgres
```

Password dalo. Ab tables banao — yeh tables **saare 5 sources** ke liye hain, kyunki Flink se yeh sab seedha yahan aayenge:

```sql
CREATE TABLE weather_data (
    id SERIAL PRIMARY KEY,
    city VARCHAR(100),
    avg_temperature FLOAT,
    avg_humidity FLOAT,
    record_count INT,
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    inserted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE iot_data (
    id SERIAL PRIMARY KEY,
    device_id VARCHAR(50),
    avg_temperature FLOAT,
    avg_humidity FLOAT,
    avg_battery FLOAT,
    record_count INT,
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    inserted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE traffic_data (
    id SERIAL PRIMARY KEY,
    avg_current_speed FLOAT,
    avg_free_flow_speed FLOAT,
    record_count INT,
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    inserted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE news_data (
    id SERIAL PRIMARY KEY,
    source_name VARCHAR(100),
    article_count INT,
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    inserted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE stocks_data (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(20),
    avg_price FLOAT,
    record_count INT,
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    inserted_at TIMESTAMP DEFAULT NOW()
);
```

**Check:**
```sql
\dt
```
Tumhe 5 tables dikhni chahiye: `weather_data`, `iot_data`, `traffic_data`, `news_data`, `stocks_data`.

### Step 5.4 — Flink Job Ko RDS Sink Ke Saath Banao (Saare 5 Sources)

Ab hum Phase 4 ke print-sink test ko replace karenge ek **production job** se jo saare 5 Kafka topics se data utha kar, process karke, RDS ki 5 tables mein likhega. JDBC JARs already Step 4.3 mein download kar li thi.

`flink-jobs/all_sources_to_rds_job.py`:

```python
from pyflink.table import EnvironmentSettings, TableEnvironment

env_settings = EnvironmentSettings.in_streaming_mode()
table_env = TableEnvironment.create(env_settings)

table_env.get_config().set(
    "pipeline.jars",
    "file:///opt/flink/jobs/lib/flink-sql-connector-kafka-3.0.2-1.18.jar;"
    "file:///opt/flink/jobs/lib/flink-connector-jdbc-3.1.2-1.18.jar;"
    "file:///opt/flink/jobs/lib/postgresql-42.7.1.jar"
)

RDS_URL = "jdbc:postgresql://YOUR_RDS_ENDPOINT:5432/postgres"
RDS_USER = "postgres"
RDS_PASSWORD = "YourStrongPassword123!"

# ---- SOURCES (Kafka) ----

table_env.execute_sql(f"""
    CREATE TABLE weather_source (
        source STRING, `timestamp` STRING, city STRING,
        temperature DOUBLE, humidity INT, weather_condition STRING, wind_speed DOUBLE,
        proc_time AS PROCTIME()
    ) WITH ('connector'='kafka','topic'='weather','properties.bootstrap.servers'='kafka:29092',
        'properties.group.id'='flink-rds-group','scan.startup.mode'='earliest-offset',
        'format'='json','json.ignore-parse-errors'='true')
""")

table_env.execute_sql(f"""
    CREATE TABLE iot_source (
        source STRING, `timestamp` STRING, device_id STRING,
        temperature DOUBLE, humidity DOUBLE, motion_detected BOOLEAN, battery_level DOUBLE,
        proc_time AS PROCTIME()
    ) WITH ('connector'='kafka','topic'='iot','properties.bootstrap.servers'='kafka:29092',
        'properties.group.id'='flink-rds-group','scan.startup.mode'='earliest-offset',
        'format'='json','json.ignore-parse-errors'='true')
""")

table_env.execute_sql(f"""
    CREATE TABLE traffic_source (
        source STRING, `timestamp` STRING, current_speed DOUBLE,
        free_flow_speed DOUBLE, confidence DOUBLE, road_closure BOOLEAN,
        proc_time AS PROCTIME()
    ) WITH ('connector'='kafka','topic'='traffic','properties.bootstrap.servers'='kafka:29092',
        'properties.group.id'='flink-rds-group','scan.startup.mode'='earliest-offset',
        'format'='json','json.ignore-parse-errors'='true')
""")

table_env.execute_sql(f"""
    CREATE TABLE news_source (
        source STRING, `timestamp` STRING, title STRING,
        source_name STRING, published_at STRING, url STRING,
        proc_time AS PROCTIME()
    ) WITH ('connector'='kafka','topic'='news','properties.bootstrap.servers'='kafka:29092',
        'properties.group.id'='flink-rds-group','scan.startup.mode'='earliest-offset',
        'format'='json','json.ignore-parse-errors'='true')
""")

table_env.execute_sql(f"""
    CREATE TABLE stocks_source (
        source STRING, `timestamp` STRING, symbol STRING,
        price STRING, change_percent STRING,
        proc_time AS PROCTIME()
    ) WITH ('connector'='kafka','topic'='stocks','properties.bootstrap.servers'='kafka:29092',
        'properties.group.id'='flink-rds-group','scan.startup.mode'='earliest-offset',
        'format'='json','json.ignore-parse-errors'='true')
""")

# ---- SINKS (RDS / JDBC) — yeh ab S3 nahi, seedha RDS hai, jaisa diagram mein hai ----

table_env.execute_sql(f"""
    CREATE TABLE weather_rds_sink (
        window_start TIMESTAMP(3), window_end TIMESTAMP(3), city STRING,
        avg_temperature DOUBLE, avg_humidity DOUBLE, record_count BIGINT
    ) WITH (
        'connector' = 'jdbc',
        'url' = '{RDS_URL}',
        'table-name' = 'weather_data',
        'username' = '{RDS_USER}',
        'password' = '{RDS_PASSWORD}'
    )
""")

table_env.execute_sql(f"""
    CREATE TABLE iot_rds_sink (
        window_start TIMESTAMP(3), window_end TIMESTAMP(3), device_id STRING,
        avg_temperature DOUBLE, avg_humidity DOUBLE, avg_battery DOUBLE, record_count BIGINT
    ) WITH (
        'connector' = 'jdbc',
        'url' = '{RDS_URL}',
        'table-name' = 'iot_data',
        'username' = '{RDS_USER}',
        'password' = '{RDS_PASSWORD}'
    )
""")

table_env.execute_sql(f"""
    CREATE TABLE traffic_rds_sink (
        window_start TIMESTAMP(3), window_end TIMESTAMP(3),
        avg_current_speed DOUBLE, avg_free_flow_speed DOUBLE, record_count BIGINT
    ) WITH (
        'connector' = 'jdbc',
        'url' = '{RDS_URL}',
        'table-name' = 'traffic_data',
        'username' = '{RDS_USER}',
        'password' = '{RDS_PASSWORD}'
    )
""")

table_env.execute_sql(f"""
    CREATE TABLE news_rds_sink (
        window_start TIMESTAMP(3), window_end TIMESTAMP(3),
        source_name STRING, article_count BIGINT
    ) WITH (
        'connector' = 'jdbc',
        'url' = '{RDS_URL}',
        'table-name' = 'news_data',
        'username' = '{RDS_USER}',
        'password' = '{RDS_PASSWORD}'
    )
""")

table_env.execute_sql(f"""
    CREATE TABLE stocks_rds_sink (
        window_start TIMESTAMP(3), window_end TIMESTAMP(3),
        symbol STRING, avg_price DOUBLE, record_count BIGINT
    ) WITH (
        'connector' = 'jdbc',
        'url' = '{RDS_URL}',
        'table-name' = 'stocks_data',
        'username' = '{RDS_USER}',
        'password' = '{RDS_PASSWORD}'
    )
""")

# ---- STATEMENT SET: run all inserts together as one Flink job ----
stmt_set = table_env.create_statement_set()

stmt_set.add_insert_sql("""
    INSERT INTO weather_rds_sink
    SELECT window_start, window_end, city, AVG(temperature), AVG(CAST(humidity AS DOUBLE)), COUNT(*)
    FROM TABLE(TUMBLE(TABLE weather_source, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE))
    GROUP BY window_start, window_end, city
""")

stmt_set.add_insert_sql("""
    INSERT INTO iot_rds_sink
    SELECT window_start, window_end, device_id, AVG(temperature), AVG(humidity), AVG(battery_level), COUNT(*)
    FROM TABLE(TUMBLE(TABLE iot_source, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE))
    GROUP BY window_start, window_end, device_id
""")

stmt_set.add_insert_sql("""
    INSERT INTO traffic_rds_sink
    SELECT window_start, window_end, AVG(current_speed), AVG(free_flow_speed), COUNT(*)
    FROM TABLE(TUMBLE(TABLE traffic_source, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE))
    GROUP BY window_start, window_end
""")

stmt_set.add_insert_sql("""
    INSERT INTO news_rds_sink
    SELECT window_start, window_end, source_name, COUNT(*)
    FROM TABLE(TUMBLE(TABLE news_source, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE))
    GROUP BY window_start, window_end, source_name
""")

stmt_set.add_insert_sql("""
    INSERT INTO stocks_rds_sink
    SELECT window_start, window_end, symbol, AVG(CAST(price AS DOUBLE)), COUNT(*)
    FROM TABLE(TUMBLE(TABLE stocks_source, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE))
    GROUP BY window_start, window_end, symbol
""")

stmt_set.execute().wait()
```

> Is file mein `YOUR_RDS_ENDPOINT` aur password ko apni actual values se replace karna mat bhoolna.

### Step 5.5 — Job Ko Chalao

Producer chal raha ho (agar band kiya tha to dobara start karo):
```bash
cd src/producers
python run_producers.py
```

Naye terminal mein Flink job submit karo:
```bash
docker exec -it jobmanager ./bin/flink run -py /opt/flink/jobs/all_sources_to_rds_job.py
```

**Check:**
1. https://localhost:8081 → "Running Jobs" mein job dikhna chahiye, status RUNNING
2. RDS mein query chalao:
```sql
SELECT * FROM weather_data ORDER BY id DESC LIMIT 5;
SELECT * FROM iot_data ORDER BY id DESC LIMIT 5;
SELECT * FROM traffic_data ORDER BY id DESC LIMIT 5;
SELECT * FROM news_data ORDER BY id DESC LIMIT 5;
SELECT * FROM stocks_data ORDER BY id DESC LIMIT 5;
```
Har table mein har 1 minute baad nayi rows aani chahiye.

> **Agar rows na aayein:** `docker logs jobmanager` aur `docker logs taskmanager` check karo. Common issues: RDS endpoint/password galat, ya RDS security group mein Docker ka IP allow nahi.

> **Yahan tak humne kya kiya?** Yeh diagram ke boxes 1 se 4 (Data Sources → Kafka → Flink → RDS) poori tarah complete ho gaye, aur exactly diagram jaisa hi hain — Flink ka data **sirf RDS** mein ja raha hai, S3 mein nahi. Ab Phase 6 mein hum RDS se S3 tak data le jayenge (DMS/Glue ETL se), jo diagram ka agla step hai.
# PHASE 6: AWS DMS + Glue ETL (RDS → S3)

## Pehle Samjho: DMS aur Glue ETL ka role kya hai?

Diagram mein box 5 "DMS / Glue ETL" hai — yeh RDS ka data S3 tak le jaata hai, **format** ko transform karte hue (e.g., Postgres rows → Parquet files for analytics).

- **AWS DMS (Database Migration Service)** = RDS se continuous/scheduled data copy karne ka tool
- **AWS Glue ETL Job** = Spark-based job jo data ko transform karta hai (column rename, type conversion, partitioning)

Hum **dono approaches** dikhayenge, lekin recommend karunga **Glue ETL Job** use karo kyunki woh simpler hai is use case ke liye (DMS zyada tar live database replication ke liye hota hai).

### Option A (Recommended): Glue ETL Job — RDS to S3

#### Step 6.1 — IAM Role Banao Glue Ke Liye

```bash
aws iam create-role \
  --role-name GlueETLRole \
  --assume-role-policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Principal": {"Service": "glue.amazonaws.com"},
      "Action": "sts:AssumeRole"
    }]
  }'

aws iam attach-role-policy --role-name GlueETLRole --policy-arn arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole
aws iam attach-role-policy --role-name GlueETLRole --policy-arn arn:aws:iam::aws:policy/AmazonS3FullAccess
aws iam attach-role-policy --role-name GlueETLRole --policy-arn arn:aws:iam::aws:policy/AmazonRDSFullAccess
```

#### Step 6.2 — Glue Connection Banao (RDS Se Connect Karne Ke Liye)

AWS Console → Glue → "Data connections" → "Create connection"
- Connection type: **JDBC**
- JDBC URL: `jdbc:postgresql://YOUR_RDS_ENDPOINT:5432/postgres`
- Username/Password: RDS credentials
- VPC, Subnet, Security group: RDS wala select karo
- Connection name: `rds-postgres-connection`

**Check:** "Test connection" button click karo — "Successfully connected" message aana chahiye.

#### Step 6.3 — Glue ETL Job Banao (Console Se, Visual ETL)

AWS Console → Glue → ETL Jobs → "Visual ETL" → "Create"

1. **Source**: "PostgreSQL" select karo, connection `rds-postgres-connection`, table `weather_data`
2. **Transform** (optional): "Change Schema" node add karo — agar columns rename karne hain
3. **Target**: "Amazon S3", format **Parquet**, path `s3://YOUR-NAME-social-analytics-pipeline/raw/weather/`, partitioned by date

Job name: `rds-to-s3-weather-job`
IAM Role: `GlueETLRole`

"Save" karo, phir "Run" karo.

**Check:**
```bash
aws s3 ls s3://YOUR-NAME-social-analytics-pipeline/raw/weather/ --recursive
```
Parquet files dikhni chahiye.

Job ka status dekho:
```bash
aws glue get-job-runs --job-name rds-to-s3-weather-job --query "JobRuns[0].JobRunState"
```
`SUCCEEDED` aana chahiye.

> Same process baaki 4 tables ke liye repeat karo (`iot_data`, `traffic_data`, `news_data`, `stocks_data`) — 5 alag Glue jobs, ya ek hi job mein multiple sources loop kar ke (advanced).

### Option B: AWS DMS (Agar Tum DMS Bhi Try Karna Chahte Ho — Optional)

Diagram mein DMS bhi mentioned hai, isliye agar tum poora architecture replicate karna chahte ho:

#### Step 6.4 — Replication Instance Banao

```bash
aws dms create-replication-instance \
  --replication-instance-identifier social-pipeline-dms \
  --replication-instance-class dms.t3.micro \
  --allocated-storage 20 \
  --publicly-accessible
```

#### Step 6.5 — Source Endpoint (RDS) Banao

```bash
aws dms create-endpoint \
  --endpoint-identifier rds-source \
  --endpoint-type source \
  --engine-name postgres \
  --server-name YOUR_RDS_ENDPOINT \
  --port 5432 \
  --database-name postgres \
  --username postgres \
  --password "YourStrongPassword123!"
```

#### Step 6.6 — Target Endpoint (S3) Banao

Pehle S3 target ke liye IAM role:
```bash
aws iam create-role --role-name dms-s3-target-role \
  --assume-role-policy-document '{
    "Version": "2012-10-17",
    "Statement": [{"Effect": "Allow", "Principal": {"Service": "dms.amazonaws.com"}, "Action": "sts:AssumeRole"}]
  }'

aws iam attach-role-policy --role-name dms-s3-target-role --policy-arn arn:aws:iam::aws:policy/AmazonS3FullAccess
```

```bash
aws dms create-endpoint \
  --endpoint-identifier s3-target \
  --endpoint-type target \
  --engine-name s3 \
  --s3-settings '{
    "BucketName": "YOUR-NAME-social-analytics-pipeline",
    "BucketFolder": "raw/dms",
    "ServiceAccessRoleArn": "arn:aws:iam::YOUR_ACCOUNT_ID:role/dms-s3-target-role"
  }'
```

#### Step 6.7 — Migration Task Banao Aur Chalao

```bash
aws dms create-replication-task \
  --replication-task-identifier rds-to-s3-task \
  --source-endpoint-arn arn:aws:dms:... \
  --target-endpoint-arn arn:aws:dms:... \
  --replication-instance-arn arn:aws:dms:... \
  --migration-type full-load \
  --table-mappings '{
    "rules": [{
      "rule-type": "selection",
      "rule-id": "1",
      "rule-name": "1",
      "object-locator": {"schema-name": "public", "table-name": "%"},
      "rule-action": "include"
    }]
  }'

aws dms start-replication-task --replication-task-arn arn:aws:dms:... --start-replication-task-type start-replication
```

**Check:**
```bash
aws dms describe-replication-tasks --query "ReplicationTasks[0].Status"
```
`stopped` (full-load complete hone ke baad) ya `running` dikhna chahiye, aur S3 mein `raw/dms/` folder mein files aani chahiye.

> **Recommendation:** GitHub README mein dono options document karo, lekin **Option A (Glue ETL)** ko primary pipeline rakho — yeh aaj kal industry mein zyada common hai is type ke use case ke liye. DMS ka mention "alternative approach explored" ke tor pe karo — yeh tumhare README ko aur impressive banayega kyunki tum trade-offs samajhte ho.

> **Yahan tak humne kya kiya?** RDS ka processed data ab S3 mein (Parquet format mein) bhi available hai, analytics ke liye ready.
# PHASE 7: Glue Crawler + Athena

## Pehle Samjho: Crawler aur Athena ka kaam kya hai?

- **Glue Crawler** = S3 ke folders ko "scan" karta hai, file format (Parquet/JSON) detect karta hai, aur ek **table schema** bana deta hai (jaise ek "menu card" jo batata hai data mein konse columns hain). Yeh schema **Glue Data Catalog** mein save hota hai.
- **Athena** = Glue Catalog ki tables ko use karke, S3 ke data pe **direct SQL query** chalata hai — bina kisi database server ke. Tum jaise normal SQL likhte ho, waise hi yahan likhoge.

Yeh tumne IoT project mein bhi kiya tha, isliye yeh phase fast hoga.

### Step 7.1 — Glue Database Banao (Catalog Ke Liye Container)

```bash
aws glue create-database --database-input '{"Name": "social_analytics_db"}'
```

**Check:**
```bash
aws glue get-database --name social_analytics_db
```

### Step 7.2 — Crawler Banao

```bash
aws glue create-crawler \
  --name social-pipeline-crawler \
  --role GlueETLRole \
  --database-name social_analytics_db \
  --targets '{
    "S3Targets": [
      {"Path": "s3://YOUR-NAME-social-analytics-pipeline/raw/"},
      {"Path": "s3://YOUR-NAME-social-analytics-pipeline/processed/"}
    ]
  }'
```

### Step 7.3 — Crawler Chalao

```bash
aws glue start-crawler --name social-pipeline-crawler
```

**Check (status, 1-2 minute baad):**
```bash
aws glue get-crawler --name social-pipeline-crawler --query "Crawler.State"
```
`READY` aana chahiye jab complete ho (process mein `RUNNING` dikhega).

Tables list karo:
```bash
aws glue get-tables --database-name social_analytics_db --query "TableList[].Name"
```
Tumhe tables dikhni chahiye jaise `weather`, `iot`, `traffic`, `news`, `stocks` (folder names ke hisaab se naam aate hain).

### Step 7.4 — Athena Setup Karo

Athena ko results store karne ke liye S3 location chahiye (already bana liya tha `athena-results/`):

```bash
aws athena create-work-group \
  --name social-pipeline-workgroup \
  --configuration '{
    "ResultConfiguration": {
      "OutputLocation": "s3://YOUR-NAME-social-analytics-pipeline/athena-results/"
    }
  }'
```

### Step 7.5 — Athena Mein Query Chalao

AWS Console → Athena → Query Editor → Workgroup `social-pipeline-workgroup` select karo, Database `social_analytics_db` select karo.

Test query:
```sql
SELECT * FROM weather LIMIT 10;
```

CLI se bhi chala sakte ho:
```bash
aws athena start-query-execution \
  --query-string "SELECT * FROM weather LIMIT 10" \
  --query-execution-context Database=social_analytics_db \
  --work-group social-pipeline-workgroup
```

Query ID milega, result fetch karo:
```bash
aws athena get-query-results --query-execution-id YOUR_QUERY_EXECUTION_ID
```

**Check:** Rows return honi chahiye weather data ke saath. Agar "Table not found" error aaye, Step 7.3 ka crawler dobara check karo (shayad path ya format match nahi hua).

Kuch aur useful queries try karo:
```sql
-- Average temperature by city
SELECT city, AVG(avg_temperature) as overall_avg_temp
FROM weather
GROUP BY city;

-- Count records by source
SELECT COUNT(*) FROM iot;
```

> **Yahan tak humne kya kiya?** S3 ka raw data ab SQL-queryable hai bina kisi database setup ke. Yeh diagram ke steps 6, 7, 8 (S3 → Crawler → Athena) complete ho gaye.

---

# PHASE 8: dbt + Snowflake — Data Transformation & Warehouse

## Pehle Samjho: dbt aur Snowflake kya karte hain?

- **Snowflake** = ek cloud data warehouse (jaise RDS lekin analytics ke liye specially designed, bohat fast large datasets pe). Yahan hum apna **final clean data** store karenge jahan se BI tools query karenge.
- **dbt (data build tool)** = SQL files likh kar data ko "transform" karne ka tool. Tum raw tables ko clean/transform karne wali SQL likhte ho, dbt unko organize, test, aur document karta hai. Isko bolte hain "**T**" in ETL — Transform layer.

Flow yeh hoga: Athena (raw queries) → dbt transforms → Snowflake (clean final tables) → BI tools

### Step 8.1 — Snowflake Free Trial Account Banao

1. https://signup.snowflake.com pe jao
2. Free trial sign up karo (30-day free trial, $400 credit milta hai)
3. Cloud provider: **AWS** select karo, same region jo tumne AWS mein use kiya (e.g., us-east-1)
4. Email verify karo, password set karo

**Check:** Snowflake web UI (Snowsight) khulna chahiye login ke baad.

### Step 8.2 — Snowflake Mein Database, Warehouse, Schema Banao

Snowsight mein "Worksheets" tab kholo, yeh SQL run karo:

```sql
CREATE WAREHOUSE social_pipeline_wh
  WITH WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE;

CREATE DATABASE social_analytics;

CREATE SCHEMA social_analytics.raw;
CREATE SCHEMA social_analytics.staging;
CREATE SCHEMA social_analytics.marts;
```

**Check:**
```sql
SHOW DATABASES;
SHOW SCHEMAS IN DATABASE social_analytics;
```
`social_analytics` database aur 3 schemas (`raw`, `staging`, `marts`) dikhne chahiye.

### Step 8.3 — S3 Se Snowflake Mein Data Load Karo

Snowflake ko S3 access dene ke liye Storage Integration banao:

```sql
CREATE STORAGE INTEGRATION s3_integration
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::YOUR_ACCOUNT_ID:role/SnowflakeS3Role'
  STORAGE_ALLOWED_LOCATIONS = ('s3://YOUR-NAME-social-analytics-pipeline/raw/', 's3://YOUR-NAME-social-analytics-pipeline/processed/');
```

> **Pehle AWS mein `SnowflakeS3Role` IAM role banana hoga.** Snowflake yeh command run karne ke baad ek "External ID" aur "AWS IAM User ARN" deta hai jo tum role ki trust policy mein add karoge. Exact steps: `DESC INTEGRATION s3_integration;` chalao, output se `STORAGE_AWS_IAM_USER_ARN` aur `STORAGE_AWS_EXTERNAL_ID` copy karo, phir AWS mein:

```bash
aws iam create-role --role-name SnowflakeS3Role \
  --assume-role-policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Principal": {"AWS": "SNOWFLAKE_IAM_USER_ARN_HERE"},
      "Action": "sts:AssumeRole",
      "Condition": {"StringEquals": {"sts:ExternalId": "SNOWFLAKE_EXTERNAL_ID_HERE"}}
    }]
  }'

aws iam attach-role-policy --role-name SnowflakeS3Role --policy-arn arn:aws:iam::aws:policy/AmazonS3FullAccess
```

Ab Snowflake mein Stage banao aur load karo:

```sql
CREATE STAGE social_analytics.raw.s3_stage
  STORAGE_INTEGRATION = s3_integration
  URL = 's3://YOUR-NAME-social-analytics-pipeline/raw/';

CREATE FILE FORMAT social_analytics.raw.parquet_format TYPE = 'PARQUET';

CREATE TABLE social_analytics.raw.weather_raw (
    city STRING, avg_temperature FLOAT, avg_humidity FLOAT,
    record_count INT, window_start TIMESTAMP, window_end TIMESTAMP
);

COPY INTO social_analytics.raw.weather_raw
  FROM @social_analytics.raw.s3_stage/weather/
  FILE_FORMAT = (FORMAT_NAME = social_analytics.raw.parquet_format)
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
```

**Check:**
```sql
SELECT COUNT(*) FROM social_analytics.raw.weather_raw;
SELECT * FROM social_analytics.raw.weather_raw LIMIT 10;
```
Rows dikhni chahiye. Same pattern baaki 4 sources (`iot`, `traffic`, `news`, `stocks`) ke liye repeat karo.

### Step 8.4 — dbt Install Aur Setup Karo

```bash
pip install dbt-snowflake
```

dbt project banao:
```bash
dbt init social_analytics_dbt
```

Yeh poochega:
- Database: `snowflake` select karo
- Account: tumhara Snowflake account identifier (URL se milta hai, e.g., `xy12345.us-east-1`)
- User: tumhara Snowflake username
- Authentication: password
- Password: tumhara Snowflake password
- Role: `ACCOUNTADMIN` (learning ke liye, production mein restrict karenge)
- Warehouse: `social_pipeline_wh`
- Database: `social_analytics`
- Schema: `staging`
- Threads: `4`

`cd social_analytics_dbt`

**Check:**
```bash
dbt debug
```
Sab checks `[OK]` honi chahiye, especially "Connection test: [OK connection ok]".

### Step 8.5 — dbt Models Banao

Folder structure (dbt khud bana deta hai `models/` folder):

```bash
mkdir -p models/staging models/marts
```

**Staging model** — `models/staging/stg_weather.sql`:
```sql
{{ config(materialized='view') }}

SELECT
    city,
    avg_temperature,
    avg_humidity,
    record_count,
    window_start,
    window_end,
    CASE
        WHEN avg_temperature > 35 THEN 'hot'
        WHEN avg_temperature < 15 THEN 'cold'
        ELSE 'moderate'
    END AS temperature_category
FROM {{ source('raw', 'weather_raw') }}
```

`models/staging/stg_iot.sql`:
```sql
{{ config(materialized='view') }}

SELECT
    device_id,
    avg_temperature,
    avg_humidity,
    avg_battery,
    record_count,
    window_start,
    window_end,
    CASE WHEN avg_battery < 20 THEN TRUE ELSE FALSE END AS low_battery_alert
FROM {{ source('raw', 'iot_raw') }}
```

`models/sources.yml` (yeh dbt ko batata hai raw tables kahan hain):
```yaml
version: 2

sources:
  - name: raw
    database: social_analytics
    schema: raw
    tables:
      - name: weather_raw
      - name: iot_raw
      - name: traffic_raw
      - name: news_raw
      - name: stocks_raw
```

**Mart model** (final business-ready table) — `models/marts/daily_environment_summary.sql`:
```sql
{{ config(materialized='table') }}

SELECT
    w.city,
    DATE(w.window_start) AS report_date,
    AVG(w.avg_temperature) AS daily_avg_temp,
    AVG(w.avg_humidity) AS daily_avg_humidity,
    w.temperature_category,
    COUNT(DISTINCT i.device_id) AS active_iot_devices
FROM {{ ref('stg_weather') }} w
LEFT JOIN {{ ref('stg_iot') }} i
    ON DATE(w.window_start) = DATE(i.window_start)
GROUP BY w.city, DATE(w.window_start), w.temperature_category
```

### Step 8.6 — dbt Models Run Karo

```bash
dbt run
```

**Check:**
Terminal mein "Completed successfully" dikhna chahiye, har model ke saamne green checkmark jaisa status.

Snowflake mein check karo:
```sql
SELECT * FROM social_analytics.staging.stg_weather LIMIT 10;
SELECT * FROM social_analytics.marts.daily_environment_summary LIMIT 10;
```

### Step 8.7 — dbt Tests Add Karo (Data Quality)

`models/staging/schema.yml`:
```yaml
version: 2

models:
  - name: stg_weather
    columns:
      - name: city
        tests:
          - not_null
      - name: avg_temperature
        tests:
          - not_null
  - name: stg_iot
    columns:
      - name: device_id
        tests:
          - not_null
          - unique
```

```bash
dbt test
```

**Check:** Saare tests `PASS` honi chahiye.

> **Yahan tak humne kya kiya?** Raw S3 data ab Snowflake mein hai, dbt ne usko staged aur transform kar ke business-ready "marts" tables banayi. Yeh diagram ke step 9, 10 (dbt → Snowflake) complete ho gaye.
# PHASE 9: Power BI + Tableau + Looker Studio — Visualization

Teeno tools Snowflake ke `marts` schema se connect honge (jahan dbt ne final clean tables banayi hain). Tumhe teeno banane zaroori nahi — agar time tight hai, koi do bhi kaafi hain achi presentation ke liye, lekin guide teeno cover karega.

### Step 9.1 — Power BI Se Snowflake Connect Karo

1. Power BI Desktop download/install karo (free): https://www.microsoft.com/en-us/power-platform/products/power-bi/desktop
2. Power BI kholo → "Get Data" → "More" → search "Snowflake" → select karo
3. Server: tumhara Snowflake account URL (e.g., `xy12345.us-east-1.snowflakecomputing.com`)
4. Warehouse: `social_pipeline_wh`
5. "OK" → Authentication: Username/Password dalo (tumhare Snowflake credentials)
6. Database `social_analytics` → schema `marts` → table `daily_environment_summary` tick karo → "Load"

**Check:** Power BI mein data table dikhna chahiye "Fields" panel mein, columns ke saath (`city`, `report_date`, `daily_avg_temp` etc.)

7. Simple visual banao: "Insert" → Bar Chart → Axis: `city`, Value: `daily_avg_temp`
8. Dashboard save karo: "File" → "Save As" → `social_pipeline_dashboard.pbix`

### Step 9.2 — Tableau Se Snowflake Connect Karo

1. Tableau Public ya Tableau Desktop (free trial) download karo: https://www.tableau.com/products/public
2. Tableau kholo → "Connect" → "To a Server" → "Snowflake"
3. Server: same Snowflake URL
4. Warehouse: `social_pipeline_wh`, Database: `social_analytics`, Schema: `marts`
5. Username/Password dalo → Sign In
6. Table `daily_environment_summary` ko canvas mein drag karo
7. "Sheet 1" tab pe jao → Visual banao (e.g., `city` ko Columns, `daily_avg_temp` ko Rows, chart type Bar)

**Check:** Chart render hona chahiye actual data ke saath.

8. Save: "File" → "Save As" → `social_pipeline.twbx`

### Step 9.3 — Looker Studio Se Snowflake Connect Karo

1. https://lookerstudio.google.com pe jao (Google account se login)
2. "Blank Report" → "Create"
3. "Add Data" → Connectors search karo "Snowflake" → connector authorize karo
4. Snowflake credentials dalo (Account, Warehouse, Database, Schema `marts`, Table `daily_environment_summary`)
5. "Connect" → "Add to Report"

**Check:** Data source connect hone ke baad, chart/table widget add karo canvas pe — data dikhna chahiye.

6. Chart add karo: Insert → Chart → Bar chart, Dimension `city`, Metric `daily_avg_temp`

7. Report share karo / link copy karo apne portfolio ke liye.

> **Tip GitHub README Ke Liye:** Har tool ka ek screenshot le lo aur README mein "Dashboards" section mein add karo. Yeh bohat professional dikhta hai aur recruiters ko visually impress karta hai.

> **Yahan tak humne kya kiya?** Diagram ke last 3 boxes (11, 12, 13 — Power BI, Tableau, Looker Studio) complete ho gaye. Ab sirf Airflow se sab kuch automate karna baki hai.
# PHASE 10: Apache Airflow — Sab Kuch Automate Karna

## Pehle Samjho: Airflow kya karta hai?

Airflow ek **scheduler/orchestrator** hai — yeh batata hai "kaunsa step pehle chalega, kaunsa uske baad, aur kab (kis schedule pe)". Diagram ke bottom mein dikhaya gaya flow:

```
Trigger Producers → Check Kafka → Flink Job Status → DMS/Glue Job → Crawler Run → Athena Query → dbt Run → Snowflake Load
```

Yeh **every 10 minutes** chalega (`schedule_interval='*/10 * * * *'`).

### Step 10.1 — Airflow Ko Docker Se Setup Karo

`docker-compose.yml` mein Airflow services add karo (yeh thora lamba hai, official Airflow setup follow karenge):

```bash
curl -LfO 'https://airflow.apache.org/docs/apache-airflow/2.8.1/docker-compose.yaml'
mv docker-compose.yaml docker-compose-airflow.yml
```

Folders banao:
```bash
mkdir -p ./dags ./logs ./plugins ./config
echo -e "AIRFLOW_UID=50000" > .env_airflow
```

> **Note:** Tumhare paas already ek `docker-compose.yml` (Kafka/Flink ke liye) hai. Airflow ko alag file (`docker-compose-airflow.yml`) mein rakho taaki conflicts na ho, aur dono ko separately chalao.

Initialize karo:
```bash
docker compose -f docker-compose-airflow.yml --env-file .env_airflow up airflow-init
```

Start karo:
```bash
docker compose -f docker-compose-airflow.yml --env-file .env_airflow up -d
```

**Check:** https://localhost:8080 (Airflow UI) — Username: `airflow`, Password: `airflow`. Login ho jana chahiye.

> **Conflict Note:** Kafka UI bhi port 8080 use kar raha tha (Phase 3 mein). Airflow ke docker-compose mein port ko `8081:8080` kar do agar conflict ho, ya Kafka UI ka port change kar do `docker-compose.yml` mein.

### Step 10.2 — AWS Aur Snowflake Connections Airflow Mein Add Karo

Airflow UI → Admin → Connections → "+" (Add new connection)

**AWS connection:**
- Connection Id: `aws_default`
- Connection Type: `Amazon Web Services`
- AWS Access Key ID: tumhari key
- AWS Secret Access Key: tumhari secret

**Snowflake connection:**
- Connection Id: `snowflake_default`
- Connection Type: `Snowflake`
- Schema: `marts`
- Login: tumhara Snowflake username
- Password: tumhara Snowflake password
- Account: tumhara account identifier
- Warehouse: `social_pipeline_wh`
- Database: `social_analytics`

Required providers install karo container mein (`requirements.txt` banao aur Dockerfile use karo, ya simple `_PIP_ADDITIONAL_REQUIREMENTS` env variable):

`docker-compose-airflow.yml` mein environment section mein add karo:
```yaml
  _PIP_ADDITIONAL_REQUIREMENTS: apache-airflow-providers-snowflake apache-airflow-providers-amazon kafka-python dbt-snowflake
```

Restart:
```bash
docker compose -f docker-compose-airflow.yml --env-file .env_airflow up -d
```

### Step 10.3 — DAG File Banao

`dags/social_pipeline_dag.py`:

```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator
from airflow.providers.amazon.aws.hooks.athena import AthenaHook
from datetime import datetime, timedelta
import json

default_args = {
    "owner": "data_engineer",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

def trigger_producers():
    import sys
    sys.path.append("/opt/airflow/src/producers")
    from run_producers import produce_all
    produce_all()

def check_kafka_topics():
    from kafka import KafkaConsumer
    consumer = KafkaConsumer(bootstrap_servers="kafka:29092", consumer_timeout_ms=5000)
    topics = consumer.topics()
    required = {"weather", "iot", "traffic", "news", "stocks"}
    missing = required - topics
    if missing:
        raise Exception(f"Missing Kafka topics: {missing}")
    print(f"All topics present: {topics}")

def check_flink_job_status():
    import requests
    response = requests.get("http://jobmanager:8081/jobs")
    jobs = response.json().get("jobs", [])
    running = [j for j in jobs if j["status"] == "RUNNING"]
    if not running:
        raise Exception("No running Flink jobs found!")
    print(f"Running Flink jobs: {len(running)}")

def run_athena_query():
    hook = AthenaHook(aws_conn_id="aws_default")
    query = "SELECT COUNT(*) FROM weather"
    execution_id = hook.run_query(
        query=query,
        query_context={"Database": "social_analytics_db"},
        result_configuration={"OutputLocation": "s3://YOUR-NAME-social-analytics-pipeline/athena-results/"},
        workgroup="social-pipeline-workgroup"
    )
    hook.poll_query_status(execution_id)
    print(f"Athena query executed: {execution_id}")

with DAG(
    dag_id="social_media_analytics_pipeline",
    default_args=default_args,
    description="End-to-end multi-source streaming analytics pipeline",
    schedule_interval="*/10 * * * *",
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["streaming", "kafka", "flink", "dbt", "snowflake"],
) as dag:

    t1_trigger_producers = PythonOperator(
        task_id="trigger_producers",
        python_callable=trigger_producers,
    )

    t2_check_kafka = PythonOperator(
        task_id="check_kafka",
        python_callable=check_kafka_topics,
    )

    t3_flink_status = PythonOperator(
        task_id="flink_job_status",
        python_callable=check_flink_job_status,
    )

    t4_dms_glue_job = GlueJobOperator(
        task_id="dms_glue_job",
        job_name="rds-to-s3-weather-job",
        aws_conn_id="aws_default",
        region_name="us-east-1",
    )

    t5_crawler_run = GlueCrawlerOperator(
        task_id="crawler_run",
        config={"Name": "social-pipeline-crawler"},
        aws_conn_id="aws_default",
    )

    t6_athena_query = PythonOperator(
        task_id="athena_query",
        python_callable=run_athena_query,
    )

    t7_dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/airflow/social_analytics_dbt && dbt run",
    )

    t8_snowflake_load = BashOperator(
        task_id="snowflake_load_verify",
        bash_command="cd /opt/airflow/social_analytics_dbt && dbt test",
    )

    # Dependency chain - exactly matching the diagram's bottom flow
    t1_trigger_producers >> t2_check_kafka >> t3_flink_status >> t4_dms_glue_job >> t5_crawler_run >> t6_athena_query >> t7_dbt_run >> t8_snowflake_load
```

### Step 10.4 — DAG Ko Airflow Mein Dikhao

DAG file already `dags/` folder mein hai (jo Airflow automatically scan karta hai). Airflow UI refresh karo.

**Check:** https://localhost:8080 → DAGs list mein `social_media_analytics_pipeline` dikhna chahiye.

### Step 10.5 — DAG Ko Manually Trigger Karo (Test Ke Liye)

Airflow UI mein DAG ke saamne "Play" button (▶️) click karo → "Trigger DAG"

**Check:**
1. Graph View mein dekho — har task box green (success) ho jana chahiye, ek ek karke
2. Agar koi task red (failed) ho, us task pe click karo → "Logs" dekho → error samajh kar fix karo
3. Common issues:
   - Connection IDs galat → Admin → Connections check karo
   - Python imports fail → `requirements.txt`/`_PIP_ADDITIONAL_REQUIREMENTS` check karo
   - Paths galat → `dags/` folder ke relative paths verify karo

### Step 10.6 — Schedule Enable Karo

DAG list mein toggle switch (left side) ko "ON" karo. Ab yeh automatically har 10 minute chalega.

**Check:** "Browse" → "DAG Runs" mein dekho, har 10 minute baad nayi run dikhni chahiye.

> **Yahan tak humne kya kiya?** Pura pipeline automated ho gaya — APIs se BI dashboards tak, sab kuch khud chal raha hai har 10 minute pe, bilkul diagram jaisa!

---

# FINAL CHECKLIST — Pura Project Verify Karo

| # | Component | Verify Command/Action | Expected Result |
|---|-----------|------------------------|------------------|
| 1 | 5 APIs | `python weather_fetcher.py` etc. | JSON data milta hai |
| 2 | Kafka Topics | Kafka UI → Topics | 5 topics with messages |
| 3 | Flink Job | https://localhost:8081 | Job "RUNNING" status |
| 4 | S3 Raw + Processed | `aws s3 ls` | Files in raw/ and processed/ |
| 5 | RDS Tables | `psql` → `SELECT * FROM weather_data` | Rows present |
| 6 | Glue ETL Job | `aws glue get-job-runs` | SUCCEEDED |
| 7 | Glue Crawler | `aws glue get-crawler` | READY, tables created |
| 8 | Athena Query | Athena console query | Results return |
| 9 | Snowflake Tables | Snowsight `SELECT * FROM marts.daily_environment_summary` | Rows present |
| 10 | dbt Tests | `dbt test` | All PASS |
| 11 | Power BI | Open .pbix | Chart renders |
| 12 | Tableau | Open .twbx | Chart renders |
| 13 | Looker Studio | Report link | Chart renders |
| 14 | Airflow DAG | https://localhost:8080 | All tasks green, runs every 10 min |

---

