# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %md 
# MAGIC # Create Flag Parameter

# COMMAND ----------

dbutils.widgets.text('incremental_flag','0')

# COMMAND ----------

incremental_flag=dbutils.widgets.get('incremental_flag')
print(incremental_flag)

# COMMAND ----------

# MAGIC %md 
# MAGIC # Creating Dimension Date

# COMMAND ----------

# MAGIC %md 
# MAGIC ### Fetch Relative Columns

# COMMAND ----------

df_src=spark.sql('''
select distinct (Date_ID) as Date_ID 
from parquet.`abfss://silver@carkavyadatalake.dfs.core.windows.net/carsales`
''')
df_src.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### dim_date_sink - Intial and Incremental (Just bring the schema if table doesnot exist)

# COMMAND ----------

#we are giving condition as 1=0 that means this condition is never true so we can bring the schema alone
#we are writing 1 as dim_date_key in the else clause because the column is not existing we are creating this new column and as  we are mentioning 1, datatype will be considered as int

if  spark.catalog.tableExists('cars_catalog.gold.dim_date') :
    df_sink=spark.sql('''
                      select dim_date_key, Date_ID
                      from cars_catalog.gold.dim_date 
                      
                      ''')

else:
    df_sink=spark.sql('''
                    select  1 as dim_date_key, Date_ID from 
                    parquet.`abfss://silver@carkavyadatalake.dfs.core.windows.net/carsales` 
                    where 1=0
    ''')
df_sink.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###filtering new records and old records

# COMMAND ----------

df_filter=df_src.join(df_sink, df_src['Date_ID']==df_sink['Date_ID'], 'left').select(df_src['Date_ID'], df_sink['dim_date_key'])
df_filter.display()
#Here all the values of dim_date_key is null that means all the data is new and we can insert it

# COMMAND ----------

# MAGIC %md
# MAGIC **df_filter_old**

# COMMAND ----------

df_filter_old=df_filter.filter(col('dim_date_key').isNotNull())
df_filter_old.display()

# COMMAND ----------

# MAGIC %md
# MAGIC **df_filter_new**

# COMMAND ----------

df_filter_new=df_filter.filter(col('dim_date_key').isNull()).select(df_src['Date_ID'])
df_filter_new.display()

# COMMAND ----------

# MAGIC %md
# MAGIC **Create Surrogate Key**

# COMMAND ----------

# MAGIC %md 
# MAGIC **Fetch the max surrogate key from the existing table**

# COMMAND ----------

if (incremental_flag=='0'):  #intial load
    max_value=1
else:
    max_value_df=spark.sql("select max(dim_date_key) from cars_catalog.gold.dim_date")
    max_value=max_value_df.collect()[0][0]+1 #convert df to list and then get the value from the list

# COMMAND ----------

# MAGIC %md 
# MAGIC **create surrogate key column and add the max surrogate key**

# COMMAND ----------

df_filter_new=df_filter_new.withColumn('dim_date_key', max_value+monotonically_increasing_id())
df_filter_new.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Final DF - df_filter_old + df_filter_new

# COMMAND ----------

df_final=df_filter_new.union(df_filter_old)
df_final.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # SCD TYPE -1 (UPSERT)

# COMMAND ----------

from delta.tables import DeltaTable

# COMMAND ----------

#Inremental Run
if spark.catalog.tableExists("cars_catalog.gold.dim_date"):
  delta_tbl= DeltaTable.forPath(spark,"abfss://gold@carkavyadatalake.dfs.core.windows.net/dim_date")
  delta_tbl.alias("trg").merge(df_final.alias("src"), "trg.dim_date_key=src.dim_date_key")\
                        .whenMatchedUpdateAll()\
                        .whenNotMatchedInsertAll()\
                        .execute()
# Intial Run
else: 
    df_final.write.format("delta")\
            .mode('overwrite')\
            .option('path','abfss://gold@carkavyadatalake.dfs.core.windows.net/dim_date')\
            .saveAsTable("cars_catalog.gold.dim_date")


# COMMAND ----------

# MAGIC %sql
# MAGIC select * from cars_catalog.gold.dim_date