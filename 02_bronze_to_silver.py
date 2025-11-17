# Databricks notebook source
# =============================================================================
# Silver Layer: Normalization and Refinement (Robust Manual Schema - V2)
#
# Description:
# This version is updated to include the 'dateReserved' field, which is
# required for the Publication Latency analysis in the Gold Layer.
# =============================================================================

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, ArrayType, DoubleType

# --- Configuration ---
BRONZE_TABLE = "cve_bronze_records"
SILVER_CORE_TABLE = "cve_silver_core"
SILVER_AFFECTED_PRODUCTS_TABLE = "cve_silver_affected_products"

# =============================================================================
# STEP 1: Load Bronze Data and Parse JSON with a Manual Schema
# =============================================================================
print("[1/3] Loading data from Bronze table and parsing JSON with a robust manual schema...")

bronze_df = spark.table(BRONZE_TABLE)

# --- UPDATED SCHEMA DEFINITION ---
cve_schema = StructType([
    StructField("cveMetadata", StructType([
        StructField("cveId", StringType(), True),
        StructField("datePublished", StringType(), True),
        StructField("dateReserved", StringType(), True), # <-- ADDED THIS LINE
        StructField("assignerShortName", StringType(), True)
    ])),
    StructField("containers", StructType([
        StructField("cna", StructType([
            StructField("descriptions", ArrayType(StructType([
                StructField("value", StringType(), True)
            ]))),
            StructField("metrics", ArrayType(StructType([
                StructField("cvssV3_1", StructType([
                    StructField("baseScore", DoubleType(), True),
                    StructField("baseSeverity", StringType(), True)
                ])),
                StructField("cvssV3_0", StructType([
                    StructField("baseScore", DoubleType(), True),
                    StructField("baseSeverity", StringType(), True)
                ]))
            ]))),
            StructField("affected", ArrayType(StructType([
                StructField("vendor", StringType(), True),
                StructField("product", StringType(), True)
            ])))
        ]))
    ]))
])
# --- END OF SCHEMA UPDATE ---

parsed_df = bronze_df.withColumn("parsed_json", F.from_json(F.col("raw_json"), cve_schema))
print("   -> JSON parsing complete.")

# =============================================================================
# STEP 2: Create the Core CVE Table
# =============================================================================
print(f"\n[2/3] Creating the '{SILVER_CORE_TABLE}' table...")

# --- UPDATED SELECT STATEMENT ---
core_cves_df = parsed_df.select(
    F.col("parsed_json.cveMetadata.cveId").alias("cve_id"),
    F.to_date(F.col("parsed_json.cveMetadata.datePublished")).alias("publication_date"),
    F.to_date(F.col("parsed_json.cveMetadata.dateReserved")).alias("date_reserved"), # <-- ADDED THIS LINE
    F.col("parsed_json.cveMetadata.assignerShortName").alias("assigner"),
    F.col("parsed_json.containers.cna.descriptions")[0].value.alias("description"),
    
    F.coalesce(
        F.col("parsed_json.containers.cna.metrics")[0].cvssV3_1.baseScore,
        F.col("parsed_json.containers.cna.metrics")[0].cvssV3_0.baseScore
    ).alias("base_score"),
    
    F.coalesce(
        F.col("parsed_json.containers.cna.metrics")[0].cvssV3_1.baseSeverity,
        F.col("parsed_json.containers.cna.metrics")[0].cvssV3_0.baseSeverity
    ).alias("base_severity")
)
# --- END OF SELECT UPDATE ---

print(f"   -> Writing {core_cves_df.count():,} records to '{SILVER_CORE_TABLE}'...")
(core_cves_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(SILVER_CORE_TABLE))
print(f"   -> ✅ Successfully created '{SILVER_CORE_TABLE}'.")

# =============================================================================
# STEP 3: Create the Affected Products Table (No changes needed here)
# =============================================================================
print(f"\n[3/3] Creating the '{SILVER_AFFECTED_PRODUCTS_TABLE}' table...")

affected_products_df = parsed_df.select(
    F.col("parsed_json.cveMetadata.cveId").alias("cve_id"),
    F.explode_outer(F.col("parsed_json.containers.cna.affected")).alias("affected_product_details")
).select(
    "cve_id",
    F.col("affected_product_details.vendor").alias("vendor"),
    F.col("affected_product_details.product").alias("product")
)

print(f"   -> Writing {affected_products_df.count():,} records to '{SILVER_AFFECTED_PRODUCTS_TABLE}'...")
(affected_products_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(SILVER_AFFECTED_PRODUCTS_TABLE))
print(f"   -> ✅ Successfully created '{SILVER_AFFECTED_PRODUCTS_TABLE}'.")

# --- Verification ---
print("\n" + "="*70)
print("✅ SILVER LAYER COMPLETE!")
print("="*70)
print("\nCore CVE Table Schema and Sample (Now with 'date_reserved'):")
spark.table(SILVER_CORE_TABLE).printSchema()
spark.table(SILVER_CORE_TABLE).show(5, truncate=False)

# COMMAND ----------

