**CVE Data Lakehouse on Databricks**

**Project Overview**
This project implements a comprehensive, three-layer data engineering pipeline on the Databricks platform to ingest, process, and analyze real-world cybersecurity data. The pipeline follows the industry-standard Medallion Architecture (Bronze → Silver → Gold) to transform raw Common Vulnerabilities and Exposures (CVE) data from its nested JSON format into structured, queryable tables and ultimately into actionable business intelligence.
The primary goal is to build a scalable and reliable system for tracking and understanding the cybersecurity vulnerability landscape of 2024, focusing on data quality, normalization, and insightful analytics.

**Technology Stack:**

Cloud Platform: Databricks Community Edition

Data Processing: Apache Spark (using PySpark and Spark SQL)

Storage Layer: Delta Lake

Data Format: JSON, Parquet (via Delta Lake)

Language: Python, SQL

Medallion Architecture Implementation
The pipeline is organized into three distinct layers, each represented by a separate Databricks notebook.

Phase 1: Environment Prerequisites

Before running the notebooks, ensure your Databricks environment is set up correctly.

Create a Compute Cluster:
Navigate to the Compute tab in the left-hand menu.

Click Create compute.
Set the Databricks Runtime Version to 13.3 LTS or any newer version.

Leave all other settings as default and create the cluster. Wait for the cluster's status icon to turn into a solid green circle.

Upload the Notebooks:

Navigate to the Workspace tab.
In your user folder, click the three dots and select Import.

Upload the three project notebooks:
01_ingest_cvelist.py
02_bronze_to_silver.py
03_exploratory_analysis.ipynb

**🥉 Bronze Layer (01_ingest_cvelist.py)**

The Bronze layer is responsible for ingesting the raw source data and preserving it in its original format.
Data Source: The official CVEProject GitHub repository, which updates continuously.

Process:

Downloads the entire CVE repository as a ZIP file.

Extracts the contents and filters the JSON records to include only those published in 2024.

Loads the data into a Spark DataFrame, preserving the full, raw JSON string for each record.

Performs critical data quality checks to ensure a valid baseline (e.g., record count, no null IDs, uniqueness).

Saves the data as a managed Delta table named cve_bronze_records.

Steps to run:

Step 1: Run the Bronze Layer Notebook
This notebook ingests the raw data and creates the initial Bronze table.

Open the 01_ingest_cvelist.py notebook.
In the top-right corner, attach it to the running cluster you created in Phase 1.

Click the Run all button at the top of the notebook.

Expected Outcome: This process will take several minutes as it downloads and processes a large amount of data. Upon successful completion, it will have created a managed Delta table named cve_bronze_records.


**🥈 Silver Layer (02_bronze_to_silver.py)**

The Silver layer refines the raw data, transforming it into clean, structured, and queryable tables.

Process:

Reads the raw JSON strings from the Bronze table.

Parses the complex, nested JSON structure using a robust, manually-defined schema.

Creates two normalized tables:
cve_silver_core: A clean table with one row per vulnerability, containing key fields like cve_id, publication_date, date_reserved, and CVSS scores.

cve_silver_affected_products: A normalized table created by using the explode_outer function on the nested affected array, linking each product back to its CVE.
Standardizes data types (e.g., converting strings to dates).

Step 2: Run the Silver Layer Notebook
This notebook reads from the Bronze table, cleans the data, and creates two new Silver tables.

Open the 02_bronze_to_silver.py notebook.

Attach it to the same running cluster.

Click the Run all button.

Expected Outcome: This notebook will parse the raw JSON from the Bronze table and create two new managed Delta tables: cve_silver_core and cve_silver_affected_products.

**🥇 Gold Layer (03_exploratory_analysis.ipynb)**

The Gold layer is designed for business intelligence and analytics. It aggregates the clean Silver data to produce high-value insights and visualizations.

Process:

Performs Exploratory Data Analysis (EDA) using Spark SQL on the Silver tables.

Generates key business insights and visualizations to answer questions about:
Risk distribution by severity.

Vulnerability trends over time.

Vendor-specific risk profiles and market concentration.

Creates aggregated views for easy consumption by BI tools or analysts.

Step 3: Run the Gold Layer Notebook
This notebook performs the final analysis and generates visualizations from the clean Silver tables.

Open the 03_exploratory_analysis.ipynb notebook.

Attach it to the same running cluster.

Click the Run all button.

Expected Outcome: This notebook will execute a series of SQL queries. Each cell will display a data table and a corresponding visualization (bar charts, line charts, etc.), providing a complete analysis of the CVE data.

Phase 3: Verification

After running all three notebooks, you can verify that the pipeline was successful.

Navigate to the Catalog tab in the left-hand menu.

In the Catalog Explorer, navigate to the workspace catalog, then the default schema.

You should see the three tables created by the pipeline listed:

cve_bronze_records

cve_silver_core

cve_silver_affected_products

Setup and Execution Guide:

To run this pipeline, follow these steps:
Clone the Repository:
code
Bash
git clone <your-repo-url>

Key Results and Screenshots
Bronze Layer Verification
The following screenshots validate the successful execution of the Bronze layer ingestion and data quality checks.

1. Record Count for 2024
This shows that over 40,000 records from 2024 were successfully processed.
<img width="977" height="313" alt="Screenshot 2025-11-16 at 10 51 49 PM" src="https://github.com/user-attachments/assets/c2a62b6d-6b47-4d20-9123-3651f9f1b863" />

2. Data Quality Assertion Results
This confirms that all data quality checks (count, nulls, uniqueness) passed successfully.

4. DESCRIBE DETAIL Output
This shows the metadata for the created Bronze Delta table, confirming its format and location.
[Screenshot of the DESCRIBE DETAIL output table]
<img width="997" height="407" alt="Screenshot 2025-11-16 at 10 53 09 PM" src="https://github.com/user-attachments/assets/31936f9e-7d04-4578-9708-9c0dde569a24" />


6. DESCRIBE EXTENDED Output
This provides extended information about the managed table, including its properties.
[Screenshot of the DESCRIBE EXTENDED output table]
<img width="658" height="405" alt="Screenshot 2025-11-16 at 10 54 21 PM" src="https://github.com/user-attachments/assets/71aef391-7ca9-423c-8417-adb840a14d06" />

**Gold Layer Analysis & Visualizations**

The Gold Layer produces several key insights into the 2024 vulnerability landscape.

1. Vulnerability Count by Severity
[Screenshot of the bar chart showing vulnerability counts by severity (Critical, High, etc.)]
<img width="1984" height="800" alt="visualization" src="https://github.com/user-attachments/assets/87f15307-5c7c-48a2-845d-4285b80300d9" />

2. Monthly Vulnerability Trends
   
[Screenshot of the line chart showing the number of CVEs published each month]
<img width="1984" height="800" alt="visualization (1)" src="https://github.com/user-attachments/assets/2d1cfa54-cfb4-49dc-b5e9-62a8c85ce7c1" />
<img width="1984" height="800" alt="visualization (3)" src="https://github.com/user-attachments/assets/25df490f-a31d-4f98-9ed5-635682a54945" />


3. Top 25 Vendors by Vulnerability Count
   
[Screenshot of the horizontal bar chart showing the top 25 most affected vendors]
<img width="1984" height="800" alt="visualization (4)" src="https://github.com/user-attachments/assets/4cf674c6-57ce-4df3-9275-c1267aab4ec5" />



4. Severity Profile of Top 10 Vendors
[Screenshot of the 100% stacked bar chart showing the risk profile for the top 10 vendors]
<img width="1984" height="800" alt="visualization (6)" src="https://github.com/user-attachments/assets/96cd12f5-5c49-464b-8fc7-d920a5e4cc4d" />
