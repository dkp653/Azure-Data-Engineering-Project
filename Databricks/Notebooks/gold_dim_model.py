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
# MAGIC # Creating Dimension Model

# COMMAND ----------

# MAGIC %md 
# MAGIC ### Fetch Relative Columns

# COMMAND ----------

df_src=spark.sql('''
select distinct (Model_ID) as Model_ID, (model_category) as Model_Category 
from parquet.`abfss://silver@carkavyadatalake.dfs.core.windows.net/carsales`
''')

# COMMAND ----------

df_src.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### dim_model_sink - Intial and Incremental

# COMMAND ----------

#we are giving condition as 1=0 that means this condition is never true so we can bring the schema alone
#we are writing 1 as dim_model_key in the else clause because the column is not existing we are creating this new column and as  we are mentioning 1, datatype will be considered as int

if  spark.catalog.tableExists('cars_catalog.gold.dim_model') :
    df_sink=spark.sql('''
                      select dim_model_key, Model_ID, Model_Category
                      from cars_catalog.gold.dim_model 
                      
                      ''')

else:
    df_sink=spark.sql('''
                    select  1 as dim_model_key, Model_ID, Model_Category from 
                    parquet.`abfss://silver@carkavyadatalake.dfs.core.windows.net/carsales` 
                    where 1=0
    ''')
df_sink.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###filtering new records and old records

# COMMAND ----------

df_filter=df_src.join(df_sink, df_src['Model_ID']==df_sink['Model_ID'], 'left').select(df_src['Model_ID'], df_src['Model_Category'],df_sink['dim_model_key'])
df_filter.display()
#Here all the values of dim_model_key is null that means all the data is new and we can insert it

# COMMAND ----------

# MAGIC %md
# MAGIC **df_filter_old**

# COMMAND ----------

df_filter_old=df_filter.filter(col('dim_model_key').isNotNull())
df_filter_old.display()

# COMMAND ----------

# MAGIC %md
# MAGIC **df_filter_new**

# COMMAND ----------

df_filter_new=df_filter.filter(col('dim_model_key').isNull()).select(df_src['Model_ID'], df_src['Model_Category'])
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
    max_value_df=spark.sql("select max(dim_model_key) from cars_catalog.gold.dim_model")
    max_value=max_value_df.collect()[0][0]+1 #convert df to list and then get the value from the list

# COMMAND ----------

# MAGIC %md 
# MAGIC **create surrogate key column and add the max surrogate key**

# COMMAND ----------

df_filter_new=df_filter_new.withColumn('dim_model_key', max_value+monotonically_increasing_id())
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
if spark.catalog.tableExists("cars_catalog.gold.dim_model"):
  delta_tbl= DeltaTable.forPath(spark,"abfss://gold@carkavyadatalake.dfs.core.windows.net/dim_model")
  delta_tbl.alias("trg").merge(df_final.alias("src"), "trg.dim_model_key=src.dim_model_key")\
                        .whenMatchedUpdateAll()\
                        .whenNotMatchedInsertAll()\
                        .execute()
# Intial Run
else: 
    df_final.write.format("delta")\
            .mode('overwrite')\
            .option('path','abfss://gold@carkavyadatalake.dfs.core.windows.net/dim_model')\
            .saveAsTable("cars_catalog.gold.dim_model")


# COMMAND ----------

# MAGIC %sql
# MAGIC select * from cars_catalog.gold.dim_model