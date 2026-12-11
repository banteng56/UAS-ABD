from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:8020/user/hadoop"

spark = SparkSession.builder.appName("UAS-Analisis-US-Accidents").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.option("header", True).csv(f"{HDFS}/raw/US_Accidents_March23.csv")

print("Jumlah baris awal:", df.count())

pilihan = df.select(
    "ID",
    F.col("Severity").cast("int").alias("Severity"),
    F.to_timestamp("Start_Time").alias("Start_Time"),
    F.to_timestamp("End_Time").alias("End_Time"),
    F.col("Distance(mi)").cast("double").alias("Distance_mi"),
    "City",
    "State",
    F.col("Temperature(F)").cast("double").alias("Temperature_F"),
    F.col("Visibility(mi)").cast("double").alias("Visibility_mi"),
    "Weather_Condition",
    "Traffic_Signal",
    "Junction",
    "Crossing",
    "Stop",
    "Sunrise_Sunset",
)

bersih = (
    pilihan.dropDuplicates(["ID"])
    .dropna(subset=["ID", "Severity", "Start_Time", "End_Time", "State", "City", "Distance_mi"])
    .fillna({"Weather_Condition": "Unknown", "Sunrise_Sunset": "Unknown"})
    .withColumn("tahun", F.year("Start_Time"))
    .withColumn("bulan", F.month("Start_Time"))
    .withColumn("hari_ke", F.dayofweek("Start_Time"))
    .withColumn("jam", F.hour("Start_Time"))
    .withColumn(
        "durasi_menit",
        (F.unix_timestamp("End_Time") - F.unix_timestamp("Start_Time")) / 60.0,
    )
    .filter((F.col("Severity") >= 1) & (F.col("Severity") <= 4))
    .filter((F.col("durasi_menit") > 0) & (F.col("durasi_menit") <= 1440))
    .filter(F.col("Distance_mi") >= 0)
)

bersih.write.mode("overwrite").parquet(f"{HDFS}/clean/us_accidents_clean")

data = spark.read.parquet(f"{HDFS}/clean/us_accidents_clean")
print("Jumlah baris bersih:", data.count())

tren_jam = (
    data.groupBy("jam")
    .agg(
        F.count("*").alias("jumlah_kecelakaan"),
        F.round(F.avg("Severity"), 2).alias("rata_severity"),
    )
    .orderBy("jam")
)
tren_jam.show(24, truncate=False)
tren_jam.write.mode("overwrite").parquet(f"{HDFS}/output/tren_jam")
tren_jam.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{HDFS}/output/tren_jam_csv")

tren_tahun = (
    data.groupBy("tahun")
    .agg(
        F.count("*").alias("jumlah_kecelakaan"),
        F.round(F.avg("Severity"), 2).alias("rata_severity"),
    )
    .orderBy("tahun")
)
tren_tahun.show(truncate=False)
tren_tahun.write.mode("overwrite").parquet(f"{HDFS}/output/tren_tahun")
tren_tahun.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{HDFS}/output/tren_tahun_csv")

tren_bulan = (
    data.groupBy("bulan")
    .agg(
        F.count("*").alias("jumlah_kecelakaan"),
        F.round(F.avg("Severity"), 2).alias("rata_severity"),
    )
    .orderBy("bulan")
)
tren_bulan.show(12, truncate=False)
tren_bulan.write.mode("overwrite").parquet(f"{HDFS}/output/tren_bulan")
tren_bulan.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{HDFS}/output/tren_bulan_csv")

tren_hari = (
    data.groupBy("hari_ke")
    .agg(
        F.count("*").alias("jumlah_kecelakaan"),
        F.round(F.avg("Severity"), 2).alias("rata_severity"),
    )
    .orderBy("hari_ke")
)
tren_hari.show(7, truncate=False)
tren_hari.write.mode("overwrite").parquet(f"{HDFS}/output/tren_hari")
tren_hari.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{HDFS}/output/tren_hari_csv")

data.createOrReplaceTempView("kecelakaan")

hotspot_state = spark.sql("""
    SELECT
        State,
        COUNT(*) AS jumlah_kecelakaan,
        ROUND(AVG(Severity), 2) AS rata_severity,
        ROUND(AVG(Distance_mi), 2) AS rata_jarak_mil,
        ROUND(AVG(durasi_menit), 2) AS rata_durasi_menit
    FROM kecelakaan
    GROUP BY State
    ORDER BY jumlah_kecelakaan DESC
    LIMIT 10
""")
hotspot_state.show(truncate=False)
hotspot_state.write.mode("overwrite").parquet(f"{HDFS}/output/hotspot_state")
hotspot_state.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{HDFS}/output/hotspot_state_csv")

hotspot_city = spark.sql("""
    SELECT
        City,
        State,
        COUNT(*) AS jumlah_kecelakaan,
        ROUND(AVG(Severity), 2) AS rata_severity,
        ROUND(AVG(Distance_mi), 2) AS rata_jarak_mil,
        ROUND(AVG(durasi_menit), 2) AS rata_durasi_menit
    FROM kecelakaan
    GROUP BY City, State
    ORDER BY jumlah_kecelakaan DESC
    LIMIT 10
""")
hotspot_city.show(truncate=False)
hotspot_city.write.mode("overwrite").parquet(f"{HDFS}/output/hotspot_city")
hotspot_city.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{HDFS}/output/hotspot_city_csv")

faktor_cuaca = (
    data.filter(F.col("Weather_Condition") != "Unknown")
    .groupBy("Weather_Condition")
    .agg(
        F.count("*").alias("jumlah_kecelakaan"),
        F.sum(F.when(F.col("Severity") >= 3, 1).otherwise(0)).alias("kecelakaan_berat"),
        F.round(F.avg("Severity"), 2).alias("rata_severity"),
    )
    .withColumn(
        "persen_berat",
        F.round((F.col("kecelakaan_berat") / F.col("jumlah_kecelakaan")) * 100, 2),
    )
    .orderBy(F.desc("jumlah_kecelakaan"))
    .limit(10)
)
faktor_cuaca.show(truncate=False)
faktor_cuaca.write.mode("overwrite").parquet(f"{HDFS}/output/faktor_cuaca")
faktor_cuaca.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{HDFS}/output/faktor_cuaca_csv")

faktor_visibilitas = (
    data.filter(F.col("Visibility_mi").isNotNull() & (F.col("Visibility_mi") >= 0))
    .withColumn(
        "kategori_visibilitas",
        F.when(F.col("Visibility_mi") < 2, "Rendah (< 2 mil)")
        .when(F.col("Visibility_mi") <= 5, "Sedang (2-5 mil)")
        .otherwise("Cerah (> 5 mil)"),
    )
    .groupBy("kategori_visibilitas")
    .agg(
        F.count("*").alias("jumlah_kecelakaan"),
        F.sum(F.when(F.col("Severity") >= 3, 1).otherwise(0)).alias("kecelakaan_berat"),
        F.round(F.avg("Severity"), 2).alias("rata_severity"),
    )
    .withColumn(
        "persen_berat",
        F.round((F.col("kecelakaan_berat") / F.col("jumlah_kecelakaan")) * 100, 2),
    )
)
faktor_visibilitas.show(truncate=False)
faktor_visibilitas.write.mode("overwrite").parquet(f"{HDFS}/output/faktor_visibilitas")
faktor_visibilitas.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{HDFS}/output/faktor_visibilitas_csv")

siang_malam = spark.sql("""
    SELECT
        Sunrise_Sunset AS waktu_hari,
        COUNT(*) AS jumlah_kecelakaan,
        SUM(CASE WHEN Severity >= 3 THEN 1 ELSE 0 END) AS kecelakaan_berat,
        ROUND((SUM(CASE WHEN Severity >= 3 THEN 1 ELSE 0 END) / COUNT(*)) * 100, 2) AS persen_berat,
        ROUND(AVG(Severity), 2) AS rata_severity,
        ROUND(AVG(durasi_menit), 2) AS rata_durasi_menit
    FROM kecelakaan
    WHERE Sunrise_Sunset IN ('Day', 'Night')
    GROUP BY Sunrise_Sunset
""")
siang_malam.show(truncate=False)
siang_malam.write.mode("overwrite").parquet(f"{HDFS}/output/siang_malam")
siang_malam.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{HDFS}/output/siang_malam_csv")

daftar_jalan = []
for kolom in ["Junction", "Traffic_Signal", "Crossing", "Stop"]:
    ringkas = (
        data.filter(F.col(kolom) == "True")
        .agg(
            F.lit(kolom).alias("fasilitas_jalan"),
            F.count("*").alias("jumlah_kecelakaan"),
            F.sum(F.when(F.col("Severity") >= 3, 1).otherwise(0)).alias("kecelakaan_berat"),
            F.round(F.avg("Severity"), 2).alias("rata_severity"),
        )
        .withColumn(
            "persen_berat",
            F.round((F.col("kecelakaan_berat") / F.col("jumlah_kecelakaan")) * 100, 2),
        )
    )
    daftar_jalan.append(ringkas)

infrastruktur_jalan = (
    daftar_jalan[0]
    .union(daftar_jalan[1])
    .union(daftar_jalan[2])
    .union(daftar_jalan[3])
    .orderBy(F.desc("jumlah_kecelakaan"))
)
infrastruktur_jalan.show(truncate=False)
infrastruktur_jalan.write.mode("overwrite").parquet(f"{HDFS}/output/infrastruktur_jalan")
infrastruktur_jalan.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{HDFS}/output/infrastruktur_jalan_csv")

profil_severity = spark.sql("""
    SELECT
        Severity,
        COUNT(*) AS jumlah_kecelakaan,
        ROUND(AVG(Distance_mi), 2) AS rata_jarak_mil,
        ROUND(AVG(durasi_menit), 2) AS rata_durasi_menit
    FROM kecelakaan
    GROUP BY Severity
    ORDER BY Severity
""")
profil_severity.show(truncate=False)
profil_severity.write.mode("overwrite").parquet(f"{HDFS}/output/profil_severity")
profil_severity.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{HDFS}/output/profil_severity_csv")

spark.stop()
