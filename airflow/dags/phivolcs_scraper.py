# airflow/dags/earthquake_scraper_dag.py

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
from bs4 import BeautifulSoup
from confluent_kafka import Producer
import json

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=1),
}

def scrape_and_publish_to_kafka():
    url = "https://earthquake.phivolcs.dost.gov.ph/"
    response = requests.get(url, timeout=10)
    soup = BeautifulSoup(response.text, "html.parser")

    table = soup.find("table")
    if not table:
        raise Exception("No table found.")

    headers = [th.get_text(strip=True) for th in table.find_all("th")]
    rows = []
    for row in table.find_all("tr")[1:]:
        cells = row.find_all("td")
        if cells:
            row_data = [cell.get_text(strip=True) for cell in cells]
            rows.append(dict(zip(headers, row_data)))

    # Set up Kafka producer
    conf = {
        'bootstrap.servers': 'kafka:9092',  # Docker network name
        'client.id': 'phivolcs-parser'
    }
    producer = Producer(conf)

    for record in rows:
        payload = json.dumps(record)
        producer.produce("earthquake_data", value=payload)
        producer.flush()

    print(f"Published {len(rows)} records to Kafka.")

# Define the DAG
with DAG(
    'phivolcs_earthquake_scraper',
    default_args=default_args,
    description='Scrape earthquake data and send to Kafka',
    schedule_interval='*/15 * * * *',  # Every 15 minutes
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['phivolcs', 'earthquake'],
) as dag:

    task_scrape_publish = PythonOperator(
        task_id='scrape_and_publish_to_kafka',
        python_callable=scrape_and_publish_to_kafka
    )

    task_scrape_publish
