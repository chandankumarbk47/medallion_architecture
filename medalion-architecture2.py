# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT * FROM `demo`.`default`.`employee_3`;

# COMMAND ----------



# COMMAND ----------

# MAGIC %sql
# MAGIC create volume demo.default.test_volume;

# COMMAND ----------

# MAGIC %sql
# MAGIC Describe detail
# MAGIC demo.default.employee_3;

# COMMAND ----------

df=spark.read.format("csv")\
  .option("header",True)\
    .option("inferSchema",True)\
      .load("/Volumes/demo/default/test_volume/employee_3")

# COMMAND ----------

df=spark.read.table("demo.default.employee_3")

# COMMAND ----------

df.printSchema()

# COMMAND ----------

bronze_df=spark.read.table("demo.default.employee_3")

# COMMAND ----------

bronze_df.printSchema()

# COMMAND ----------

bronze_df.display()

# COMMAND ----------

bronze_df.write.mode("overwrite") \
    .saveAsTable("demo.default.employee_bronze")

# COMMAND ----------

silver_df=bronze_df.dropDuplicates()
silver_df=silver_df.fillna({"city":"shivamoga"})
silver_df = silver_df.fillna({"salary":44400})

# COMMAND ----------

silver_df.display()

# COMMAND ----------

from pyspark.sql.functions import col
silver_df=silver_df.withColumn("bonus",col("salary")*0.20)
silver_df.display()

# COMMAND ----------

silver_df=silver_df.withColumnRenamed("emp_id","employee_id")
silver_df.display()

# COMMAND ----------

from pyspark.sql.functions import *
silver_df=silver_df.withColumn('curr_date',current_date())
silver_df.display()

# COMMAND ----------

silver_df.write.mode("overwrite") \
    .option("overwriteSchema","true")\
    .saveAsTable("demo.default.employee_silver")

# COMMAND ----------

from pyspark.sql.functions import sum, count, avg

gold_df = silver_df.groupBy("department") .agg(
                      sum("salary").alias("total_salary"),
                     count("*").alias("employee_count"),
                       avg("salary").alias("avg_salary"))

# COMMAND ----------

gold_df.display()

# COMMAND ----------

gold_df.write.mode("overwrite") \
    .option("overwriteSchema","true")\
    .saveAsTable("demo.default.employee_gold")
