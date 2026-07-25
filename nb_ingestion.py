# Azure Blob Storage access info
blob_account_name = "azureopendatastorage"
blob_container_name = "nyctlc"
blob_relative_path = "yellow"

workspace_name = "ws_cicd_basic"
lakehouse_name = "lh_cicd_basic"

# Construct connection path
wasbs_path = f'wasbs://{blob_container_name}@{blob_account_name}.blob.core.windows.net/{blob_relative_path}'
print(wasbs_path)

# Read parquet data from Azure Blob Storage path
blob_df = spark.read.parquet(wasbs_path)

# Declare file name    
file_name = "yellow_taxi"

# Construct destination path
output_parquet_path = f"abfss://{workspace_name}@onelake.dfs.fabric.microsoft.com/{lakehouse_name}.Lakehouse/Files/Raw/{file_name}"

print(output_parquet_path)

# Load the first 1000 rows as a Parquet file
blob_df.limit(10000).write.mode("overwrite").parquet(output_parquet_path)

from pyspark.sql.functions import col, to_timestamp, current_timestamp, year, month

# Read the parquet data from the specified path
raw_df = spark.read.parquet(output_parquet_path)   

# Add dataload_datetime column with current timestamp
filtered_df = raw_df.withColumn("dataload_datetime", current_timestamp())

# Filter columns to exclude any NULL values in storeAndFwdFlag
filtered_df = filtered_df.filter(raw_df["storeAndFwdFlag"].isNotNull())

# Load the filtered data into a Delta table
table_name = "yellow_taxi"  # Replace with your desired table name
filtered_df.write.format("delta").mode("append").saveAsTable("yellow_taxi")

# Display results
display(filtered_df.limit(1))