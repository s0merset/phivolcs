from bs4 import BeautifulSoup
from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
import time
import pandas as pd

def scrape_earthquake_records(num_records=10):
    """
    Scrape earthquake records from PHIVOLCS website
    """
    website = 'https://earthquake.phivolcs.dost.gov.ph/'
    
    # Setup Chrome options
    options = Options()
    # Uncomment to run headless
    # options.add_argument('--headless')
    options.add_argument('--disable-blink-features=AutomationControlled')
    
    # Initialize driver
    print("Starting Chrome browser...")
    driver = webdriver.Chrome(options=options)
    
    try:
        # Navigate to website
        print(f"Navigating to {website}...")
        driver.get(website)
        
        # Wait for page to load
        wait = WebDriverWait(driver, 15)
        
        # Wait for the earthquake table to load
        # The table might be in different elements, we'll try common ones
        print("Waiting for earthquake data to load...")
        time.sleep(5)  # Give time for dynamic content
        
        # Try to find the earthquake records table
        # Common selectors for PHIVOLCS earthquake data
        earthquake_data = []
        
        try:
            # Try finding table rows - adjust selector based on actual HTML
            # This is a common pattern for earthquake listings
            rows = driver.find_elements(By.CSS_SELECTOR, "table tbody tr")
            
            if not rows:
                # Try alternative selectors
                rows = driver.find_elements(By.CSS_SELECTOR, ".earthquake-list tr")
            if not rows:
                rows = driver.find_elements(By.XPATH, "//table//tr")
            
            print(f"Found {len(rows)} rows in table")
            
            # Limit to requested number of records
            rows = rows[:num_records]
            
            for i, row in enumerate(rows, 1):
                try:
                    cells = row.find_elements(By.TAG_NAME, "td")
                    
                    if len(cells) >= 4:  # Assuming at least 4 columns
                        record = {
                            'No': i,
                            'Date_Time': cells[0].text.strip() if len(cells) > 0 else '',
                            'Magnitude': cells[1].text.strip() if len(cells) > 1 else '',
                            'Location': cells[2].text.strip() if len(cells) > 2 else '',
                            'Depth': cells[3].text.strip() if len(cells) > 3 else '',
                        }
                        
                        # Add extra columns if they exist
                        if len(cells) > 4:
                            record['Latitude'] = cells[4].text.strip()
                        if len(cells) > 5:
                            record['Longitude'] = cells[5].text.strip()
                        
                        earthquake_data.append(record)
                        
                except Exception as e:
                    print(f"Error parsing row {i}: {e}")
                    continue
            
        except Exception as e:
            print(f"Error finding table: {e}")
            
            # Alternative: Try to get all text and parse
            print("\nAttempting alternative scraping method...")
            body_text = driver.find_element(By.TAG_NAME, "body").text
            print("Page content preview:")
            print(body_text[:500])
        
        # Print results
        print("\n" + "="*80)
        print(f"SCRAPED {len(earthquake_data)} EARTHQUAKE RECORDS")
        print("="*80 + "\n")
        
        if earthquake_data:
            # Display as formatted table
            for record in earthquake_data:
                print(f"Record #{record['No']}")
                for key, value in record.items():
                    if key != 'No':
                        print(f"  {key}: {value}")
                print()
            
            # Save to CSV
            df = pd.DataFrame(earthquake_data)
            filename = 'phivolcs_earthquakes.csv'
            df.to_csv(filename, index=False)
            print(f"\n✓ Data saved to {filename}")
            
            return earthquake_data
        else:
            print("⚠ No earthquake data found!")
            print("\nPage title:", driver.title)
            print("\nPlease check the page manually to identify correct selectors.")
            
            # Save screenshot for debugging
            driver.save_screenshot('phivolcs_page.png')
            print("Screenshot saved as 'phivolcs_page.png' for debugging")
            
            return None
        
    except Exception as e:
        print(f"\n❌ Error occurred: {e}")
        driver.save_screenshot('error_screenshot.png')
        print("Error screenshot saved as 'error_screenshot.png'")
        return None
        
    finally:
        # Close browser
        print("\nClosing browser...")
        driver.quit()

# Run the scraper
if __name__ == "__main__":
    print("PHIVOLCS Earthquake Data Scraper")
    print("="*80)
    
    # Scrape top 10 records
    records = scrape_earthquake_records(num_records=10)
    
    if records:
        print(f"\n✓ Successfully scraped {len(records)} earthquake records!")
    else:
        print("\n⚠ Scraping incomplete. Check the output above for details.")
