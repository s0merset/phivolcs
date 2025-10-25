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
    num_records = context['params'].get('num_records', 10)  # None = all records
    kafka_topic = context['params'].get('kafka_topic', 'earthquake-data')
    bootstrap_servers = context['params'].get('bootstrap_servers', ['localhost:9092'])
    batch_size = context['params'].get('batch_size', 100)  # Batch size for progress updates

    # Setup Kafka Producer with optimizations
    print("Initializing Kafka Producer...")
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda v: v.encode('utf-8') if v else None,
        acks='all',
        retries=3,
        linger_ms=10,  # Batch messages for 10ms for efficiency
        compression_type='gzip'  # Compress data for faster transmission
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
    published_count = 0

    try:
        # Navigate to website
        print(f"Navigating to {website}...")
        driver.get(website)
        
        # Wait for page to load
        print("Waiting for Earthquake Data to Load...")
        time.sleep(5)

        # Use JavaScript to extract data (avoids stale element issues)
        print("Extracting earthquake data using JavaScript...")
        
        script = """
        const rows = document.querySelectorAll('table tbody tr');
        const data = [];
        
        rows.forEach((row) => {
            const cells = row.querySelectorAll('td');
            if (cells.length >= 6) {
                data.push({
                    date_time: cells[0].textContent.trim().replace(/\\s+/g, ' '),
                    latitude: cells[1].textContent.trim(),
                    longitude: cells[2].textContent.trim(),
                    depth: cells[3].textContent.trim(),
                    magnitude: cells[4].textContent.trim(),
                    location: cells[5].textContent.trim().replace(/\\s+/g, ' ')
                });
            }
        });
        
        return data;
        """
        
        raw_data = driver.execute_script(script)
        total_found = len(raw_data)
        print(f"Found {total_found} earthquake records")
        
        # Limit to specified number of records (or scrape all if None)
        if num_records is not None:
            raw_data = raw_data[:num_records]
            print(f"Limiting to {num_records} records")
        else:
            print(f"Processing ALL {total_found} records...")
        
        total_to_process = len(raw_data)
        
        # Process and publish to Kafka with batching
        for i, raw_record in enumerate(raw_data, 1):
            try:
                record = {
                    'timestamp': datetime.now().isoformat(),
                    'record_id': f"eq_{int(time.time())}_{i}",
                    'date_time': raw_record['date_time'],
                    'latitude': raw_record['latitude'],
                    'longitude': raw_record['longitude'],
                    'depth': raw_record['depth'],
                    'magnitude': raw_record['magnitude'],
                    'location': ' '.join(raw_record['location'].split()),  # Clean extra whitespace
                    'source': website,
                    'scraped_at': datetime.now().isoformat(),
                    'dag_run_id': context['run_id']
                }

                earthquake_data.append(record)

                # Publish to Kafka asynchronously (don't wait for each)
                producer.send(
                    kafka_topic,
                    key=record['record_id'],
                    value=record
                )
                
                published_count += 1
                
                # Flush and show progress every batch_size records
                if i % batch_size == 0:
                    producer.flush()
                    percentage = (i / total_to_process) * 100
                    print(f"📤 Published {i}/{total_to_process} records ({percentage:.1f}%)")

            except Exception as e:
                print(f"⚠️  Error processing record {i}: {e}")
                continue

        # Final flush to ensure all messages are sent
        producer.flush()
        
        print(f"\n{'='*80}")
        print(f"✅ Successfully scraped and published {published_count} records to Kafka")
        print(f"📊 Success rate: {(published_count/total_to_process)*100:.1f}%")
        print(f"{'='*80}\n")

        # Push data count to XCom (don't push all records if too many)
        context['task_instance'].xcom_push(key='records_count', value=len(earthquake_data))
        
        # Only push records if reasonable size (< 1000)
        if len(earthquake_data) < 1000:
            context['task_instance'].xcom_push(key='records', value=earthquake_data)
        else:
            print(f"⚠️  Skipping XCom push of {len(earthquake_data)} records (too large)")

        return earthquake_data

    except Exception as e:
        print(f"❌ Error during scraping: {e}")
        import traceback
        traceback.print_exc()
        raise

    finally:
        print("🧹 Closing browser and KafkaProducer...")
        driver.quit()
        producer.close()
        print("✅ Cleanup complete")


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
    










        



























    







