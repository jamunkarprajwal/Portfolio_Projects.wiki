# End to End ETL Pipeline on Mobile Sales Data using azure cloud services

Steps 👍 

1. Raw data available in blob container 
2. extracting the file into azure databricks performing transformations using Pyspark 
3. storing transformed data into azure sql server database


Essential Technologies and Skills

1.Azure cloud services - Blob storage , Azure Databricks , Azure SQL Server

2.Programming Language- Pyspark, Python , SQL
 
--------------------------------------------------------------------------------------------------------------------------------------------------------



**Steps to Follow on Azure Databricks Notebook:**


**Build connection between azure databricks and blob container:**
`dbutils.fs.mount(
source = 'wasbs://databricksdemo@1stazurestorageaccount.blob.core.windows.net',
mount_point = '/mnt/blobstorage3',
extra_configs = {'fs.azure.account.key.1stazurestorageaccount.blob.core.windows.net':'crbHnyfRO/gG7OVtSQgI2CZaBw6qGpyzLgLDvXz+6GhP/FdYHujhC9mZFZMXfOxZO7Z9bIrFDlN1+AStla7tsQ=='}
)`


`databricksdemo = replace with your blob container name
@1stazurestorageaccount = replace with your storage account of azure` 

**Reading the File and displaying the data from container to azure databricks:**

`from pyspark.sql.functions import * 
import urllib
df=spark.read.format("csv").load("/mnt/blobstorage1/Business Intel_Phone Sales_Prep with Calendar Table.csv")
display(df)`

**# Performing transformation on file using Pyspark**

`file_location = "/mnt/blobstorage1/Business Intel_Phone Sales_Prep with Calendar Table.csv"
file_type = "csv"
#CSV options
infer_schema = "true"
first_row_is_header = "true"
delimiter = ","`

`df = spark.read.format(file_type) \
  .option("inferSchema", infer_schema) \
  .option("header", first_row_is_header) \
  .option("sep", delimiter) \
  .load(file_location)
display(df)`


**It gives structure of table:**
`df.printSchema()`

**Create new table using given values:**
`df_1=df.groupBy(["Country","Distributor","Brand","Operator"]).sum("Sales").withColumnRenamed("sum(Sales)","Total_sales")
display(df_1)`


**Filter rows based on specific conditions:**
`df_2= df_1.filter(df_1['Total_sales'] > 10000)
display(df_2)`


**Sort the DataFrame by one or more columns:**
`df_3= df_1.sort("Total_sales", ascending=False)
display(df_3)`


**Apply additional transformations using DataFrame function:**
`df_4= df_3.withColumn("Total_sales_in_millions", df_3["Total_sales"] / 1000000)
display(df_4)`


**Calculate the maximum sales for each brand:**
`df_5= df_3.groupBy("Brand").max("Total_Sales")
display(df_5)`


`
from pyspark.sql.functions import when
new_df = df_3.withColumn("Sales_category", when(df_3["Total_sales"] > 1000, "High").otherwise("Low"))
display(new_df)`


**Now connect databrick to sql server database and store the data :**
`
from pyspark.sql import SparkSession 
spark = SparkSession.builder \
    .appName("Databricks to SQL Server") \
    .getOrCreate()
jdbc_url = "jdbc:sqlserver://databricks12.database.windows.net:1433;databaseName=SampleDB"
table_name = "sample"
connection_properties = {
    "user": "prajwal",
    "password": "Demo@123",
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
}
df.write.jdbc(url=jdbc_url, table="sample", mode="overwrite", properties=connection_properties)`

