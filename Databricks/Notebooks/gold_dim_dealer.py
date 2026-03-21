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
# MAGIC # Creating Dimension Dealer

# COMMAND ----------

# MAGIC %md 
# MAGIC ### Fetch Relative Columns

# COMMAND ----------

df_src=spark.sql('''
select distinct (Dealer_ID) as Dealer_ID, (DealerName) as DealerName 
from parquet.`abfss://silver@carkavyadatalake.dfs.core.windows.net/carsales`
''')
df_src.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### dim_dealer_sink - Intial and Incremental (Just bring the schema if table doesnot exist)

# COMMAND ----------

#we are giving condition as 1=0 that means this condition is never true so we can bring the schema alone
#we are writing 1 as dim_dealer_key in the else clause because the column is not existing we are creating this new column and as  we are mentioning 1, datatype will be considered as int

if  spark.catalog.tableExists('cars_catalog.gold.dim_dealer') :
    df_sink=spark.sql('''
                      select dim_dealer_key, Dealer_ID, dealerName
                      from cars_catalog.gold.dim_dealer
                      
                      ''')

else:
    df_sink=spark.sql('''
                    select  1 as dim_dealer_key, Dealer_ID, DealerName from 
                    parquet.`abfss://silver@carkavyadatalake.dfs.core.windows.net/carsales` 
                    where 1=0
    ''')
df_sink.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###filtering new records and old records

# COMMAND ----------

df_filter=df_src.join(df_sink, df_src['Dealer_ID']==df_sink['Dealer_ID'], 'left').select(df_src['Dealer_ID'], df_src['DealerName'],df_sink['dim_dealer_key'])
df_filter.display()
#Here all the values of dim_dealer_key is null that means all the data is new and we can insert it

# COMMAND ----------

# MAGIC %md
# MAGIC **df_filter_old**

# COMMAND ----------

df_filter_old=df_filter.filter(col('dim_dealer_key').isNotNull())
df_filter_old.display()

# COMMAND ----------

# MAGIC %md
# MAGIC **df_filter_new**

# COMMAND ----------

df_filter_new=df_filter.filter(col('dim_dealer_key').isNull()).select(df_src['Dealer_ID'], df_src['DealerName'])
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
    max_value_df=spark.sql("select max(dim_dealer_key) from cars_catalog.gold.dim_dealer")
    max_value=max_value_df.collect()[0][0]+1 #convert df to list and then get the value from the list

# COMMAND ----------

# MAGIC %md 
# MAGIC **create surrogate key column and add the max surrogate key**

# COMMAND ----------

df_filter_new=df_filter_new.withColumn('dim_dealer_key', max_value+monotonically_increasing_id())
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
if spark.catalog.tableExists("cars_catalog.gold.dim_dealer"):
  delta_tbl= DeltaTable.forPath(spark,"abfss://gold@carkavyadatalake.dfs.core.windows.net/dim_dealer")
  delta_tbl.alias("trg").merge(df_final.alias("src"), "trg.dim_dealer_key=src.dim_dealer_key")\
                        .whenMatchedUpdateAll()\
                        .whenNotMatchedInsertAll()\
                        .execute()
# Intial Run
else: 
    df_final.write.format("delta")\
            .mode('overwrite')\
            .option('path','abfss://gold@carkavyadatalake.dfs.core.windows.net/dim_dealer')\
            .saveAsTable("cars_catalog.gold.dim_dealer")


# COMMAND ----------

# MAGIC %sql
# MAGIC select * from cars_catalog.gold.dim_dealer