from pyspark.sql import SparkSession, functions as F

GOLD = "/data/gold/rrc"
SILVER = "/data/silver/rrc/lease_production"
OUT = "/data/export/bigquery"
MAX_ROWS = 2_000_000          # filas por archivo → archivos muy por debajo de 100 MB
SILVER_DESDE = 2015

spark = SparkSession.builder.appName("rrc_export_bigquery").getOrCreate()


def export(df, nombre, un_archivo=False):
    if un_archivo:
        df = df.coalesce(1)
    (df.write.mode("overwrite")
       .option("maxRecordsPerFile", MAX_ROWS)
       .parquet(f"{OUT}/{nombre}"))
    print(f"{nombre:28} exportada")


# Gold pequeñas: un archivo cada una
for t in ["month_status", "production_state_month", "production_district_month"]:
    export(spark.read.parquet(f"{GOLD}/{t}"), t, un_archivo=True)

# Gold grandes: estaban particionadas por carpeta; al escribir sin partitionBy, cycle_year queda como columna
for t in ["production_operator_month", "production_field_month"]:
    export(spark.read.parquet(f"{GOLD}/{t}"), t)

# Silver delgado: claves + volúmenes + calidad, desde 2015 (el filtro usa partition pruning al leer)
slim = (spark.read.parquet(SILVER)
        .filter(F.col("cycle_year") >= SILVER_DESDE)
        .select("oil_gas_code", "district_no", "lease_no", "operator_no", "field_no",
                "cycle_year", "cycle_month", "prod_date",
                "oil_bbl", "cond_bbl", "gas_mcf", "csgd_mcf", "boe", "dq_status"))
export(slim, "lease_production_slim")

spark.stop()
