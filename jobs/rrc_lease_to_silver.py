from pyspark.sql import SparkSession, functions as F

BRONZE     = "/data/bronze/rrc/og_lease_cycle"
DSV        = "/data/raw/rrc/dsv"
SILVER     = "/data/silver/rrc/lease_production"
QUARANTINE = "/data/silver/rrc/lease_production_quarantine"

spark = SparkSession.builder.appName("rrc_lease_to_silver").getOrCreate()


def read_dsv(name):
    return (spark.read.option("header", True).option("sep", "}")
            .option("quote", "\u0000")
            .csv(f"{DSV}/{name}_DATA_TABLE.dsv"))


# ---------- 1. Dimensiones: solo las columnas necesarias, limpias ----------
dim_operator = read_dsv("OG_OPERATOR_DW").select(
    "OPERATOR_NO",
    F.trim("P5_STATUS_CODE").alias("operator_p5_status"),
    F.lit(True).alias("_has_operator"),
)
dim_field = read_dsv("OG_FIELD_DW").select(
    "FIELD_NO",
    F.trim("FIELD_CLASS").alias("field_class"),
    F.trim("FIELD_H2S_FLAG").alias("field_h2s_flag"),
    F.trim("WILDCAT_FLAG").alias("field_wildcat_flag"),
    F.lit(True).alias("_has_field"),
)
dim_lease = read_dsv("OG_REGULATORY_LEASE_DW").select(
    "OIL_GAS_CODE", "DISTRICT_NO", "LEASE_NO",
    F.trim("LEASE_SEVERANCE_FLAG").alias("lease_severance_flag"),
    F.trim("LEASE_OFF_SCHED_FLAG").alias("lease_off_sched_flag"),
    F.lit(True).alias("_has_lease"),
)

# ---------- 2. Regla de calidad: dq_status ----------
b = spark.read.parquet(BRONZE)

flag = F.col("PROD_REPORT_FILED_FLAG")
prod_total = (F.col("LEASE_OIL_PROD_VOL") + F.col("LEASE_GAS_PROD_VOL")
              + F.col("LEASE_COND_PROD_VOL") + F.col("LEASE_CSGD_PROD_VOL"))

dq_status = (
    F.when(flag.isNull(), "missing_flag")
     .when(flag == "N", F.when(prod_total > 0, "flag_mismatch").otherwise("not_reported"))
     .when(flag == "Y", F.when(prod_total > 0, "reported").otherwise("reported_zero"))
     .otherwise("unknown_flag")
)

# Estados cuyo volumen es confiable; en los demás el volumen pasa a NULL
VALID = ["reported", "reported_zero", "flag_mismatch"]


def vol(c):
    return F.when(F.col("dq_status").isin(VALID), F.col(c))


# ---------- 3. Joins con broadcast (LEFT: no se pierde ningún hecho) ----------
j = (
    b.withColumn("dq_status", dq_status)
     .join(F.broadcast(dim_operator), "OPERATOR_NO", "left")
     .join(F.broadcast(dim_field), "FIELD_NO", "left")
     .join(F.broadcast(dim_lease), ["OIL_GAS_CODE", "DISTRICT_NO", "LEASE_NO"], "left")
)

# ---------- 4. Modelo silver: nombres claros, unidades explícitas ----------
silver = (
    j.select(
        F.col("OIL_GAS_CODE").alias("oil_gas_code"),
        F.col("DISTRICT_NO").alias("district_no"),
        F.col("DISTRICT_NAME").alias("district_name"),
        F.col("LEASE_NO").alias("lease_no"),
        F.col("LEASE_NAME").alias("lease_name"),
        F.col("OPERATOR_NO").alias("operator_no"),
        F.col("OPERATOR_NAME").alias("operator_name"),
        F.col("FIELD_NO").alias("field_no"),
        F.col("FIELD_NAME").alias("field_name"),
        F.col("FIELD_TYPE").alias("field_type"),
        F.col("GAS_WELL_NO").alias("gas_well_no"),
        F.col("PROD_DATE").alias("prod_date"),
        F.col("CYCLE_YEAR").alias("cycle_year"),
        F.col("CYCLE_MONTH").alias("cycle_month"),
        vol("LEASE_OIL_PROD_VOL").alias("oil_bbl"),
        vol("LEASE_COND_PROD_VOL").alias("cond_bbl"),
        vol("LEASE_GAS_PROD_VOL").alias("gas_mcf"),
        vol("LEASE_CSGD_PROD_VOL").alias("csgd_mcf"),
        "dq_status",
        "operator_p5_status", "field_class", "field_h2s_flag", "field_wildcat_flag",
        "lease_severance_flag", "lease_off_sched_flag",
        F.coalesce("_has_operator", F.lit(False)).alias("dq_has_operator"),
        F.coalesce("_has_field", F.lit(False)).alias("dq_has_field"),
        F.coalesce("_has_lease", F.lit(False)).alias("dq_has_lease"),
    )
    .withColumn("liquids_bbl", F.col("oil_bbl") + F.col("cond_bbl"))
    .withColumn("gas_total_mcf", F.col("gas_mcf") + F.col("csgd_mcf"))
    .withColumn("boe", F.round(F.col("liquids_bbl") + F.col("gas_total_mcf") / 6, 2))
    .withColumn("_processed_at", F.current_timestamp())
)

# ---------- 5. Escribir silver ----------
(silver.write.mode("overwrite")
       .partitionBy("cycle_year")
       .parquet(SILVER))

# ---------- 6. Cuarentena (se lee desde silver: no recalcula el pipeline) ----------
s = spark.read.parquet(SILVER)
quarantine = s.filter(
    F.col("dq_status").isin("flag_mismatch", "missing_flag", "unknown_flag")
    | ~F.col("dq_has_operator") | ~F.col("dq_has_field") | ~F.col("dq_has_lease")
)
quarantine.write.mode("overwrite").parquet(QUARANTINE)

# ---------- 7. Resumen de calidad ----------
print("\n=== Resumen por dq_status ===")
(s.groupBy("dq_status")
  .agg(F.count("*").alias("filas"),
       F.round(F.sum("boe") / 1e6, 1).alias("boe_millones"))
  .orderBy(F.desc("filas"))
  .show())

print(f"Filas en cuarentena: {spark.read.parquet(QUARANTINE).count():,}")

spark.stop()