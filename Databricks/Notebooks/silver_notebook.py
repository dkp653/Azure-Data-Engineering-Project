# Databricks notebook source
# MAGIC %md
# MAGIC # Data Reading

# COMMAND ----------

df=spark.read.format('parquet')\
  .option('inferschema',True)\
  .load('abfss://bronze@carkavyadatalake.dfs.core.windows.net/rawdata')

# COMMAND ----------

df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Data Transformation

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

df=df.withColumn('model_category',split(col('Model_ID'),"-")[0])
df.display()

# COMMAND ----------

#just to see how we can cast, we are not saving the change here
df.withColumn('Units_Sold',col('Units_Sold').cast(StringType())).printSchema()

# COMMAND ----------

df=df.withColumn('RevPerUnit',col('Revenue')/col('Units_Sold'))
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # AD-HOC

# COMMAND ----------

#no of units sold in each branch per year and sort by year (in ascendingorder) and sort by sum(unitssold) in (descending order) so we can see the best unitssold first
df.groupBy('Year','BranchName').agg(sum('Units_Sold').alias('Total_Units')).sort("Year","Total_Units",ascending=[1,0]).display()

# COMMAND ----------

display(df.groupBy('Year','BranchName').agg(sum('Units_Sold').alias('Total_Units')).sort("Year","Total_Units",ascending=[1,0]))

# COMMAND ----------

# MAGIC %md
# MAGIC # Writing Data into Silver
# MAGIC

# COMMAND ----------

df.write.format('parquet')\
        .mode('overwrite')\
        .option('path','abfss://silver@carkavyadatalake.dfs.core.windows.net/carsales')\
        .save()

# COMMAND ----------

# MAGIC %md 
# MAGIC # Querying Silver Data

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from parquet.`abfss://silver@carkavyadatalake.dfs.core.windows.net/carsales`