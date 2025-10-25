# test_scraper.py
import sys
sys.path.append('/Users/macbookpro/phivolcs/airflow/dags')
from phivolcs_scraper import scrape_and_publish_to_kafka, validate_data
import time

def test_scraper_full():
    """Test scraper with ALL records and immediate publishing"""
    
    mock_context = {
        'params': {
            'num_records': None,  # None = scrape ALL records
            'kafka_topic': 'earthquake-data',
            'bootstrap_servers': ['localhost:9092'],
            'batch_size': 100  # Progress update every 100 records
        },
        'run_id': f'full_scrape_{int(time.time())}',
        'task_instance': type('obj', (object,), {
            'xcom_push': lambda self, key, value: print(f"XCom Push: {key}={len(value) if isinstance(value, list) else value}"),
            'xcom_pull': lambda self, task_ids, key: None
        })()
    }
    
    print("\n" + "="*80)
    print("🚀 STARTING FULL SCRAPE - ALL RECORDS")
    print("="*80 + "\n")
    
    start_time = time.time()
    
    try:
        result = scrape_and_publish_to_kafka(**mock_context)
        elapsed_time = time.time() - start_time
        
        print("\n" + "="*80)
        print("✅ SCRAPE COMPLETE!")
        print("="*80)
        print(f"📊 Total Records: {len(result)}")
        print(f"⏱️  Time Taken: {elapsed_time:.2f} seconds")
        print(f"⚡ Rate: {len(result)/elapsed_time:.2f} records/second")
        print("="*80 + "\n")
        
        return result
        
    except Exception as e:
        print(f"\n❌ Full scrape failed: {e}")
        import traceback
        traceback.print_exc()
        return None


def test_scraper_small():
    """Test scraper with small batch (for quick testing)"""
    
    mock_context = {
        'params': {
            'num_records': 10,
            'kafka_topic': 'earthquake-data',
            'bootstrap_servers': ['localhost:9092']
        },
        'run_id': 'small_test_001',
        'task_instance': type('obj', (object,), {
            'xcom_push': lambda self, key, value: print(f"XCom Push: {key}={len(value) if isinstance(value, list) else value}"),
            'xcom_pull': lambda self, task_ids, key: None
        })()
    }
    
    print("\n" + "="*80)
    print("🧪 STARTING SMALL TEST - 10 RECORDS")
    print("="*80 + "\n")
    
    try:
        result = scrape_and_publish_to_kafka(**mock_context)
        print(f"\n✅ Small test passed! Got {len(result)} records\n")
        return result
    except Exception as e:
        print(f"\n❌ Small test failed: {e}\n")
        import traceback
        traceback.print_exc()
        return None


def test_validation():
    """Test data validation"""
    
    mock_context = {
        'params': {},
        'task_instance': type('obj', (object,), {
            'xcom_push': lambda self, key, value: None,
            'xcom_pull': lambda self, task_ids, key: 10
        })()
    }
    
    try:
        validate_data(**mock_context)
        print("✅ Validation test passed!\n")
    except Exception as e:
        print(f"❌ Validation test failed: {e}\n")


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description='Test PHIVOLCS Scraper')
    parser.add_argument('--mode', choices=['full', 'small', 'validate', 'all'], 
                       default='small', help='Test mode to run')
    
    args = parser.parse_args()
    
    if args.mode == 'full':
        test_scraper_full()
    elif args.mode == 'small':
        test_scraper_small()
    elif args.mode == 'validate':
        test_validation()
    else:  # all
        # Run small test first
        print("Running small test first...\n")
        small_result = test_scraper_small()
        
        if small_result:
            print("\n" + "="*80)
            response = input("✅ Small test passed. Proceed with FULL scrape of ALL records? (yes/no): ")
            print("="*80 + "\n")
            
            if response.lower() in ['yes', 'y']:
                test_scraper_full()
            else:
                print("❌ Full scrape cancelled by user.\n")
        
        test_validation()
