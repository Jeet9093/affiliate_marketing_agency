# India Affiliate Marketing Agencies Scraper 🚀

A powerful data extraction project that captured comprehensive contact information for affiliate marketing agencies and companies operating across India. 

By leveraging targeted search queries on **DuckDuckGo Search (DDGS)** and scraping localized business data from **Google Maps**, this project maps out the affiliate marketing ecosystem across the country. It serves as a massive B2B lead generation database for businesses looking to partner with local affiliate networks, digital marketing agencies, and media buyers.

## 📊 Dataset Overview

* **Total Records Extracted:** 20,000+ unique agency records
* **Geographic Coverage:** 1,500+ cities across all Indian states and Union Territories
* **Data Sources:** Google Maps & DuckDuckGo Search (DDGS)
* **Target Industry:** Affiliate Marketing, Digital Marketing, and Advertising Agencies

## 🗂️ Extracted Data Fields
For every agency captured, the dataset includes (where available):
* [x] Company / Agency Name
* [x] Contact Number (Phone/Mobile)
* [x] Email Address
* [x] Full Physical Address
* [x] City & State
* [x] Website URL
* [x] Google Maps Rating & Review Count

## 🛠️ Tech Stack & Tools
* **Language:** Python 3.x
* **Search & Discovery:** DuckDuckGo Search API / DDGS Scraper (for finding agency web footprints)
* **Maps Scraping:** Google Maps Scraper / Outscraper / Selenium (for extracting localized contact details)
* **Data Handling:** `pandas` (for data cleaning, merging sources, and removing duplicates)
* **Storage Format:** CSV / Excel (`.xlsx`)

## 📈 Key Insights & Use Cases
* **B2B Lead Generation:** Instantly target affiliate partners in specific tier-1, tier-2, or tier-3 Indian cities.
* **Market Mapping:** Analyze the density of digital marketing and affiliate agencies across different regions of India.
* **Cold Outreach:** Scale email or telephonic outreach campaigns with a verified regional database.

## 📁 Repository Structure
```text
├── data/
│   ├── raw_extracted_agencies.csv    # Raw data immediately after scraping
│   └── cleaned_india_affiliates.csv  # Final cleaned data (no duplicates)
├── scrapers/
│   ├── ddgs_search_scraper.py        # Script for DuckDuckGo discovery
│   └── gmaps_scraper.py              # Script for Google Maps data extraction
├── README.md
└── requirements.txt
