# Databricks notebook source
# MAGIC %md
# MAGIC # Assignment 1: Bronze Layer Example - CVE 2024 Data Ingestion
# MAGIC **DIC 587 - Data Intensive Computing - Fall 2025**
# MAGIC
# MAGIC This notebook implements the Bronze layer of our medallion architecture:
# MAGIC - Downloads CVEProject/cvelistV5 repository 
# MAGIC - Filters to 2024 vulnerabilities only (~40,000 records)
# MAGIC - Stores raw JSON as Delta tables with ACID guarantees
# MAGIC - Demonstrates streaming data ingestion patterns
# MAGIC
# MAGIC **Learning Objectives:**
# MAGIC - Understand Bronze layer concepts (raw data preservation)
# MAGIC - Practice JSON schema-on-read with PySpark
# MAGIC - Learn Delta Lake table registration
# MAGIC - Handle large-scale data downloads programmatically

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME workspace.default.assignment1;

# COMMAND ----------

# Bronze Layer - Managed Table Version
# Databricks handles storage location automatically
# Works even when volumes/DBFS are restricted!

import os
import json
import zipfile
import urllib.request
import shutil
from datetime import datetime

print("=" * 70)
print("CVE 2024 Bronze Layer - Managed Table Edition")
print("Databricks handles storage - no paths needed!")
print("=" * 70)

# =============================================================================
# STEP 1: Download CVE Data
# =============================================================================
print("\n[1/5] Downloading CVE repository...")

TEMP_DIR = "/tmp/cve_managed"
if os.path.exists(TEMP_DIR):
    shutil.rmtree(TEMP_DIR)
os.makedirs(TEMP_DIR)

zip_file = f"{TEMP_DIR}/cves.zip"
url = "https://github.com/CVEProject/cvelistV5/archive/refs/heads/main.zip"

print("Downloading...")
with urllib.request.urlopen(url) as resp:
    content = resp.read()

with open(zip_file, 'wb') as f:
    f.write(content)

print(f"Downloaded {len(content) / 1_000_000:.1f} MB")

# Extract
with zipfile.ZipFile(zip_file) as z:
    z.extractall(TEMP_DIR)

json_path = f"{TEMP_DIR}/cvelistV5-main/cves"

# =============================================================================
# STEP 2: Filter in Python
# =============================================================================
print("\n[2/5] Filtering to 2024...")

cve_list = []
files_seen = 0

for dirpath, dirnames, filenames in os.walk(json_path):
    for file in filenames:
        if not file.endswith('.json'):
            continue
        
        files_seen += 1
        filepath = os.path.join(dirpath, file)
        
        try:
            with open(filepath, 'r') as f:
                cve = json.load(f)
            
            pub = cve.get('cveMetadata', {}).get('datePublished', '')
            
            if pub.startswith('2024'):
                cve_list.append({
                    'cve_id': cve.get('cveMetadata', {}).get('cveId', 'UNKNOWN'),
                    'published_date': pub,
                    'raw_json': json.dumps(cve)
                })
        except:
            pass
        
        if files_seen % 10000 == 0:
            print(f"   Files: {files_seen:,} | 2024: {len(cve_list):,}")

print(f"\nScanned: {files_seen:,}")
print(f"2024 CVEs: {len(cve_list):,}")

if len(cve_list) < 30000:
    raise ValueError(f"Only found {len(cve_list):,} records")

# =============================================================================
# STEP 3: Python → Spark (In-Memory)
# =============================================================================
print("\n[3/5] Converting to Spark DataFrame...")

from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql import functions as F

schema = StructType([
    StructField("cve_id", StringType(), False),
    StructField("published_date", StringType(), True),
    StructField("raw_json", StringType(), False)
])

spark_rows = [
    Row(
        cve_id=item['cve_id'],
        published_date=item['published_date'],
        raw_json=item['raw_json']
    )
    for item in cve_list
]

df = spark.createDataFrame(spark_rows, schema)
df = df.withColumn("ingested_at", F.current_timestamp())

print(f"Created DataFrame: {df.count():,} rows")

# =============================================================================
# STEP 4: Save as Managed Table (Databricks picks location)
# =============================================================================
print("\n[4/5] Creating managed Delta table...")

TABLE_NAME = "cve_bronze_records"

# Drop if exists
spark.sql(f"DROP TABLE IF EXISTS {TABLE_NAME}")

# Write as managed table - Databricks handles storage!
df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(TABLE_NAME)

print(f"✓ Managed table created: {TABLE_NAME}")
print("✓ Storage location managed by Databricks")

# =============================================================================
# STEP 5: Verification
# =============================================================================
print("\n[5/5] Quality checks...")

verify_df = spark.table(TABLE_NAME)

total = verify_df.count()
nulls = verify_df.filter(F.col("cve_id").isNull()).count()
unique = verify_df.select("cve_id").distinct().count()

print(f"\n Results:")
print(f"   Total: {total:,}")
print(f"   Nulls: {nulls}")
print(f"   Unique: {unique:,}")

# Checks
assert total >= 30000
assert nulls == 0
assert unique == total

print("\n ALL CHECKS PASSED!")

print(f"\n 1. Count: {total:,}")

print("\n 2. Table Details:")
spark.sql(f"DESCRIBE DETAIL {TABLE_NAME}").show(truncate=False)

print("\n 3. Sample Data:")
verify_df.select("cve_id", "published_date").show(10, truncate=False)

print("\n 4. Schema:")
verify_df.printSchema()

print("\n 5. Table Info:")
spark.sql(f"DESCRIBE EXTENDED {TABLE_NAME}").show(truncate=False)

print("\n" + "=" * 70)
print("BRONZE LAYER COMPLETE!")
print("=" * 70)
print(f"\n Table name: {TABLE_NAME}")
print(f" Storage: Managed by Databricks")
print(f" Persists across sessions (usually)")
print(f"\n Query: SELECT * FROM {TABLE_NAME}")