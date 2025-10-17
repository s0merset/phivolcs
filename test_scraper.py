# test_scraper.py
import sys
sys.path.append('/Users/macbookpro/phivolcs/airflow/dags')

from phivolcs_scraper import scrape_and_publish_to_kafka, validate_data

# Mock the context object
mock_context = {
    'params': {
        'num_records': 5,
        'kafka_topic': 'test-earthquake-data',
        'bootstrap_servers': ['localhost:9092']
    },
    'run_id': 'manual_test_001',
    'task_instance': type('obj', (object,), {
        'xcom_push': lambda self, key, value: print(f"XCom Push: {key}={value}"),
        'xcom_pull': lambda self, task_ids, key: 5  # Mock return value
    })()
}

# Test the scraper function
try:
    result = scrape_and_publish_to_kafka(**mock_context)
    print(f"✓ Scraper test passed! Got {len(result)} records")
except Exception as e:
    print(f"✗ Scraper test failed: {e}")

# Test validation function
try:
    validate_data(**mock_context)
    print("✓ Validation test passed!")
except Exception as e:
    print(f"✗ Validation test failed: {e}")
