# DAG 
# Scrape Data from Phivolcs and then publish to Kafka Topic
from airflow import DAG
from airflow.operators.python import PythonOperator   
import pendulum
from datetime import datetime, timedelta
from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from kafka import KafkaProducer
import json
import time

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depend_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def scrape_and_publish_to_kafka(**context):
    website = 'https://earthquake.phivolcs.dost.gov.ph/'
    num_records = context['params'].get('num_records, 10')
    kafka_topic = context['params'].get('kafka_topic', 'earthquake-data')
    bootstrap_servers = context['params'].get('bootstrap_servers', ['localhost:9092'])


    # Setup Kafka Producer
    print("Initializing Kafka Producer...")
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda v: v.encode('utf-8') if v else None,
        acks='all',
        retries=3
    )

    # Setup Chrome Options for containerized environment
    options = Options()
    options.add_argument('--headless')
    options.add_argument('--no-sandbox')
    options.add_argument('--disable-dev-shm-usage')
    options.add_argument('--disable-gpu')
    options.add_argument('--window-size=1920,1080')

    # Initialize Driver
    print("Starting Chrome browser...")
    driver = webdriver.Chrome(options=options)

    earthquake_data = []

    try:
        # Navigate to website
        print(f"Navigating to {website}...")
        driver.get(website)
        
        # Wait for page to load
        wait = WebDriverWait(driver, 15)
        print("Waiting for Earthquake Data to Load...")
        time.sleep(5)


        # Find earthquake records table
        try:
            rows = driver.find_elements(By.CSS_SELECTOR, "table tbody tr")
            if not rows:
                rows = driver.find_elements(By.CSS_SELECTOR, ".earthquake-list tr")
            if not rows:
                rows = driver.find_elements(By.XPATH, "//table//tr")

            print(f"Found {len(rows)} rows in table")
            
            # Limit to specified number of records
            rows = rows[:num_records]
            
            for i, row in enumerate(rows, 1):
                try:
                    cells = row.find_elements(By.TAG_NAME, "td")
                    if len(cells) >= 4:
                        record = {
                            'timestamp': datetime.now().isoformat(),
                            'record_id': f"eq_{int(time.time())}_{i}",
                            'date_time': cells[0].text.strip(),
                            'latitude': cells[1].text.strip(),
                            'longitude': cells[2].text.strip(),
                            'depth': cells[3].text.strip(),
                            'magnitude': cells[4].text.strip(),
                            'location': cells[5].text.strip(),
                            'source': website,
                            'scraped_at': datetime.now().isoformat(),
                            'dag_run_id': context['run_id']
                        }

                        earthquake_data.append(record)

                        # Publish to Kafka
                        print(f"Publishing record {i} to Kafka topic '{kafka_topic}'...")
                        future = producer.send(
                            kafka_topic,
                            key=record['record_id'],
                            value=record
                        )
                        
                        # Wait for confirmation
                        try:
                            record_metadata = future.get(timeout=10)
                            print(f"Record {i} published to partition {record_metadata.partition} at offset {record_metadata.offset}")
                        except Exception as e:
                            print(f"Failed to publish record {i}: {e}")
                            raise

                except Exception as e:
                    print(f"Error processing row {i}: {e}")
                    continue


            # Flush
            producer.flush()
            print(f"Successfully scraped and published {len(earthquake_data)} records to Kafka")

            # Push data count 
            context['task_instance'].xcom_push(key='records_count', value=len(earthquake_data))
            context['task_instance'].xcom_push(key='records', value=earthquake_data)

            return earthquake_data

        except Exception as e:
            print(f"Error finding earthquake data: {e}")
            raise


    except Exception as e:
        print(f"Error during scraping data: {e}")
        raise

    finally:
        print("Closing browser and KafkaProducer")
        driver.quit()
        producer.close()


def validate_data(**context):
    ti = context['task_instance']
    records_count = ti.xcom_pull(task_ids='scrape_and_publish_to_kafka', key='records_count')

    if records_count is None or records_count == 0:
        raise ValueError("No records were scraped!")

    print(f"Validation Passed: {records_count} records were successfully processed ")
    return records_count


# Define DAG
with DAG(
    'phivolcs_earthquake_scraper',
    default_args=default_args,
    description='Scrape earthquake data from PHIVOLCS and publish to Kafka',
    schedule='@daily',
    start_date=pendulum.today().subtract(days=1),
    catchup=False,
    tags=['earthquake', 'scraping', 'kafka'],
    params={
        'num_records': 10,
        'kafka_topic': 'earthquake_data',
        'bootstrap_servers': ['localhost:9092']
    }
) as dag:
    
    # Task 1: Scrape and Publish to Kakfka
    scrape_task = PythonOperator(
        task_id='scrape_and_publish',
        python_callable=scrape_and_publish_to_kafka,
    )

    # Task 2: Validate Data
    validate_task = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data,
    )

    # Set Task Dependencies
    scrape_task >> validate_task
    










        



























    







