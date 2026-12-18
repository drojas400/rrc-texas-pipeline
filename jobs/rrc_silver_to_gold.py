from pyspark.sql import SparkSession, Window, functions as F

SILVER = "/data/silver/rrc/lease_production"
DSV = "/data/raw/rrc/dsv"
GOLD = "/data/gold/rrc"
MARGIN_PP = 3.0                      # puntos sobre la línea base para marcar "incomplete"
VALID = ["reported", "reported_zero", "flag_mismatch"]
METRICS = ["oil_bbl", "cond_bbl", "liquids_bbl", "gas_mcf", "csgd_mcf", "gas_total_mcf", "boe"]

spark = SparkSession.builder.appName("rrc_silver_to_gold").getOrCreate()


def read_dsv(name):
    return (spark.read.option("header", True).option("sep", "}")
            .option("quote", "\u0000").csv(f"{DSV}/{name}_DATA_TABLE.dsv"))


s = spark.read.parquet(SILVER)

# ---------- 1. Último mes con producción según la RRC ----------
newest = int(read_dsv("GP_DATE_RANGE_CYCLE").first()["NEWEST_PROD_CYCLE_YEAR_MONTH"])
print(f"NEWEST_PROD_CYCLE (RRC): {newest}")

# ---------- 2. month_status: calendario de calidad ----------
sin_reporte = F.col("dq_status").isin("not_reported", "missing_flag").cast("int")

ms = (s.groupBy("cycle_year", "cycle_month")
       .agg(F.count("*").alias("leases_total"),
            F.sum(sin_reporte).alias("leases_sin_reporte"))
       .withColumn("ym", F.col("cycle_year") * 100 + F.col("cycle_month"))
       .withColumn("pct_sin_reporte",
                   F.round(100 * F.col("leases_sin_reporte") / F.col("leases_total"), 2)))

# Mediana de los 12 meses ANTERIORES (ventana móvil; ~400 filas, una sola partición está bien)
w = Window.orderBy("ym").rowsBetween(-12, -1)
ms = (ms.withColumn("prev", F.array_sort(F.collect_list("pct_sin_reporte").over(w)))
        .withColumn("baseline_12m", F.expr("""
            CASE WHEN size(prev) = 0 THEN NULL
                 ELSE round((element_at(prev, CAST(floor((size(prev) + 1) / 2) AS INT))
                           + element_at(prev, CAST(ceil((size(prev) + 1) / 2) AS INT))) / 2, 2)
            END"""))
        .drop("prev")
        .withColumn("month_status",
                    F.when(F.col("ym") > newest, "no_data")
                     .when(F.col("pct_sin_reporte") > F.col("baseline_12m") + MARGIN_PP, "incomplete")
                     .otherwise("complete"))
        .withColumn("prod_date", F.make_date("cycle_year", "cycle_month", F.lit(1))))

status = F.broadcast(ms.select("cycle_year", "cycle_month", "month_status"))

# ---------- 3. Dimensiones (nombre ACTUAL, uno por código) ----------
dim_district = F.broadcast(read_dsv("GP_DISTRICT").select(
    F.col("DISTRICT_NO").alias("district_no"), F.col("DISTRICT_NAME").alias("district_name")))
dim_operator = F.broadcast(read_dsv("OG_OPERATOR_DW").select(
    F.col("OPERATOR_NO").alias("operator_no"), F.trim("OPERATOR_NAME").alias("operator_name")))
dim_field = F.broadcast(read_dsv("OG_FIELD_DW").select(
    F.col("FIELD_NO").alias("field_no"), F.trim("FIELD_NAME").alias("field_name"),
    F.col("DISTRICT_NAME").alias("field_district_name")))


# ---------- 4. Agregación genérica de producción ----------
def produccion(keys):
    aggs = [F.sum(c).alias(c) for c in METRICS] + [
        F.count("*").alias("leases_total"),
        F.sum(F.col("dq_status").isin(VALID).cast("int")).alias("leases_reported"),
        F.sum((F.col("boe") > 0).cast("int")).alias("leases_producing"),
    ]
    g = s.groupBy(*keys, "cycle_year", "cycle_month").agg(*aggs)
    d = F.col("days_in_month")
    return (g.withColumn("prod_date", F.make_date("cycle_year", "cycle_month", F.lit(1)))
             .withColumn("days_in_month", F.dayofmonth(F.last_day("prod_date")))
             .withColumn("oil_bbl_d", F.round(F.col("oil_bbl") / d, 2))
             .withColumn("liquids_bbl_d", F.round(F.col("liquids_bbl") / d, 2))
             .withColumn("gas_mcf_d", F.round(F.col("gas_total_mcf") / d, 2))
             .withColumn("boe_d", F.round(F.col("boe") / d, 2))
             .join(status, ["cycle_year", "cycle_month"], "left"))


state = produccion([])
district = produccion(["district_no"]).join(dim_district, "district_no", "left")
operator = produccion(["operator_no"]).join(dim_operator, "operator_no", "left")
field = produccion(["field_no"]).join(dim_field, "field_no", "left")

# ---------- 5. Escritura ----------
ms.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/month_status")
state.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/production_state_month")
district.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/production_district_month")
operator.write.mode("overwrite").partitionBy("cycle_year").parquet(f"{GOLD}/production_operator_month")
field.write.mode("overwrite").partitionBy("cycle_year").parquet(f"{GOLD}/production_field_month")

# ---------- 6. Resumen ----------
for t in ["month_status", "production_state_month", "production_district_month",
          "production_operator_month", "production_field_month"]:
    print(f"{t:28} {spark.read.parquet(f'{GOLD}/{t}').count():>12,} filas")

print("\n=== month_status (últimos 8 meses) ===")
(spark.read.parquet(f"{GOLD}/month_status")
      .select("cycle_year", "cycle_month", "pct_sin_reporte", "baseline_12m", "month_status")
      .orderBy(F.desc("cycle_year"), F.desc("cycle_month")).show(8))

spark.stop()
