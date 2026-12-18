from pyspark.sql import SparkSession, functions as F

SRC = "/data/raw/rrc/dsv/OG_LEASE_CYCLE_DATA_TABLE.dsv"
DST = "/data/bronze/rrc/og_lease_cycle"

SCHEMA = """
  OIL_GAS_CODE STRING, DISTRICT_NO STRING, LEASE_NO STRING,
  CYCLE_YEAR INT, CYCLE_MONTH INT, CYCLE_YEAR_MONTH STRING,
  LEASE_NO_DISTRICT_NO STRING, OPERATOR_NO STRING, FIELD_NO STRING,
  FIELD_TYPE STRING, GAS_WELL_NO STRING, PROD_REPORT_FILED_FLAG STRING,
  LEASE_OIL_PROD_VOL DOUBLE, LEASE_OIL_ALLOW DOUBLE, LEASE_OIL_ENDING_BAL DOUBLE,
  LEASE_GAS_PROD_VOL DOUBLE, LEASE_GAS_ALLOW DOUBLE, LEASE_GAS_LIFT_INJ_VOL DOUBLE,
  LEASE_COND_PROD_VOL DOUBLE, LEASE_COND_LIMIT DOUBLE, LEASE_COND_ENDING_BAL DOUBLE,
  LEASE_CSGD_PROD_VOL DOUBLE, LEASE_CSGD_LIMIT DOUBLE, LEASE_CSGD_GAS_LIFT DOUBLE,
  LEASE_OIL_TOT_DISP DOUBLE, LEASE_GAS_TOT_DISP DOUBLE, LEASE_COND_TOT_DISP DOUBLE,
  LEASE_CSGD_TOT_DISP DOUBLE,
  DISTRICT_NAME STRING, LEASE_NAME STRING, OPERATOR_NAME STRING, FIELD_NAME STRING
"""

spark = SparkSession.builder.appName("rrc_lease_to_bronze").getOrCreate()

df = (
    spark.read
    .option("header", True)
    .option("sep", "}")
    .option("quote", "\u0000")   # desactiva comillas: los nombres pueden traer "
    .option("mode", "PERMISSIVE")
    .schema(SCHEMA)
    .csv(SRC)
)

df = (
    df.withColumn("GAS_WELL_NO", F.trim("GAS_WELL_NO"))
      .withColumn("PROD_DATE", F.make_date("CYCLE_YEAR", "CYCLE_MONTH", F.lit(1)))
      .withColumn("_ingested_at", F.current_timestamp())
)

print(f"Particiones de lectura: {df.rdd.getNumPartitions()}")

(df.write
   .mode("overwrite")
   .partitionBy("CYCLE_YEAR")
   .parquet(DST))

# Verificación leyendo el Parquet (mucho más rápido que el DSV)
out = spark.read.parquet(DST)
print(f"Filas escritas: {out.count():,}")
out.groupBy("CYCLE_YEAR").count().orderBy("CYCLE_YEAR").show(40)

spark.stop()