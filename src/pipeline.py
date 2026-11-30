import argparse, os, requests
from pyspark.sql import SparkSession, functions as F, types as T

URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"

def run(start_date, end_date, min_magnitude=0.0, output="data", limit=20000):
    params = dict(format="geojson", starttime=start_date, endtime=end_date,
                  minmagnitude=min_magnitude, orderby="time-asc", limit=limit)
    response = requests.get(URL, params=params, timeout=90)
    response.raise_for_status()
    features = response.json().get("features", [])
    rows = []
    for item in features:
        p = item.get("properties") or {}
        c = (item.get("geometry") or {}).get("coordinates") or [None, None, None]
        rows.append((item.get("id"), p.get("time"), p.get("mag"), p.get("magType"),
                     p.get("place"), c[0], c[1], c[2], p.get("tsunami"),
                     p.get("felt"), p.get("sig"), p.get("url")))
    if not rows:
        raise RuntimeError("USGS returned no events for this date range.")
    schema = T.StructType([
        T.StructField("event_id",T.StringType()), T.StructField("time_ms",T.LongType()),
        T.StructField("magnitude",T.DoubleType()), T.StructField("magnitude_type",T.StringType()),
        T.StructField("place",T.StringType()), T.StructField("longitude",T.DoubleType()),
        T.StructField("latitude",T.DoubleType()), T.StructField("depth_km",T.DoubleType()),
        T.StructField("tsunami",T.IntegerType()), T.StructField("felt_reports",T.IntegerType()),
        T.StructField("significance",T.IntegerType()), T.StructField("event_url",T.StringType())])
    spark = SparkSession.builder.appName("GlobalEarthquakeAnalytics").config("spark.sql.session.timeZone","UTC").getOrCreate()
    bronze = spark.createDataFrame(rows, schema)
    bronze.write.mode("overwrite").parquet(f"{output}/bronze/earthquakes")

    silver = (bronze.withColumn("event_time",F.to_timestamp(F.from_unixtime(F.col("time_ms")/1000)))
        .withColumn("event_month",F.date_format("event_time","yyyy-MM"))
        .withColumn("magnitude_band",F.when(F.col("magnitude")<2,"Below 2.0")
            .when(F.col("magnitude")<4,"2.0–3.9").when(F.col("magnitude")<5,"4.0–4.9")
            .when(F.col("magnitude")<6,"5.0–5.9").when(F.col("magnitude")<7,"6.0–6.9").otherwise("7.0+"))
        .withColumn("depth_band",F.when(F.col("depth_km")<70,"Shallow")
            .when(F.col("depth_km")<300,"Intermediate").otherwise("Deep"))
        .dropDuplicates(["event_id"]))
    valid = (silver.filter(F.col("event_id").isNotNull() & F.col("event_time").isNotNull()
        & F.col("magnitude").isNotNull() & F.col("depth_km").isNotNull() & (F.col("depth_km")>=0)
        & F.col("latitude").between(-90,90) & F.col("longitude").between(-180,180)))
    valid.write.mode("overwrite").parquet(f"{output}/silver/earthquakes")
    os.makedirs(f"{output}/gold",exist_ok=True)

    monthly = valid.groupBy("event_month").agg(F.count("*").alias("earthquake_count"),
        F.round(F.avg("magnitude"),2).alias("avg_magnitude"),
        F.round(F.max("magnitude"),2).alias("max_magnitude"),
        F.round(F.avg("depth_km"),2).alias("avg_depth_km")).orderBy("event_month")
    mags = valid.groupBy("magnitude_band").agg(F.count("*").alias("earthquake_count"))
    depths = valid.groupBy("depth_band").agg(F.count("*").alias("earthquake_count"))
    top = valid.orderBy(F.desc("magnitude")).limit(100)
    for df,name in [(monthly,"monthly_summary"),(mags,"magnitude_summary"),
                    (depths,"depth_summary"),(top,"top_earthquakes")]:
        df.toPandas().to_csv(f"{output}/gold/{name}.csv",index=False)
    print("Bronze:",bronze.count(),"Silver valid:",valid.count())
    spark.stop()

if __name__ == "__main__":
    ap=argparse.ArgumentParser()
    ap.add_argument("--start-date",default="2025-01-01")
    ap.add_argument("--end-date",default="2025-12-31")
    ap.add_argument("--min-magnitude",type=float,default=0.0)
    ap.add_argument("--output-dir",default="data")
    a=ap.parse_args()
    run(a.start_date,a.end_date,a.min_magnitude,a.output_dir)
