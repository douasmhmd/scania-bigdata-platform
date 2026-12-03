"""
Job Structured Streaming - inference en temps reel (voie chaude).
Charge le modele v1 au demarrage, lit les releves du topic scania.live,
predit le risque de reparation dans les 48 pas et ecrit les predictions
dans PostgreSQL de facon idempotente (exactly-once).
"""
import os

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, IntegerType, LongType,
                               DoubleType, StringType, MapType)
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array

HDFS = "hdfs://namenode:8020"
MODEL_PATH = f"{HDFS}/models/scania_pdm/v1"
MODEL_VERSION = "v1"
SPECS = f"{HDFS}/lakehouse/reference/test_specifications.csv"
CHECKPOINT = f"{HDFS}/checkpoints/inference_live"
QUERY_NAME = "inference_live"
PG = dict(host="postgres", port=5432, dbname="scania", user="scania",
          password=os.environ["POSTGRES_PASSWORD"])

EVENT_SCHEMA = StructType([
    StructField("schema_version", IntegerType()),
    StructField("event_id", StringType()),
    StructField("vehicle_id", LongType()),
    StructField("time_step", DoubleType()),
    StructField("produced_at", StringType()),
    StructField("readings", MapType(StringType(), DoubleType())),
])

spark = SparkSession.builder.appName("inference-live").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 1. Modele charge au demarrage (preparations + GBT + seuil)
model = PipelineModel.load(MODEL_PATH)
num_cols = model.stages[0].getInputCols()      # colonnes vues par l'Imputer a l'entrainement
cat_cols = model.stages[1].getInputCols()      # colonnes vues par le StringIndexer
sensor_cols = [c for c in num_cols if c != "time_step"]
print(f"Modele {MODEL_VERSION} charge : {len(num_cols)} numeriques, {len(cat_cols)} categorielles")

# 2. Specifications des camions du test (table statique)
specs = spark.read.csv(SPECS, header=True, inferSchema=True).select("vehicle_id", *cat_cols)

# 3. Flux Kafka -> memes colonnes qu'a l'entrainement
events = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", "kafka:29092")
          .option("subscribe", "scania.live")
          .option("startingOffsets", "earliest")
          .option("maxOffsetsPerTrigger", 5000)
          .load()
          .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
          .select("e.*"))

features = (events
            .select("event_id", "vehicle_id", "time_step", "produced_at",
                    *[F.col("readings")[c].alias(c) for c in sensor_cols])
            .join(specs, on="vehicle_id", how="left"))   # jointure flux-statique

predictions = (model.transform(features)
               .select("event_id", "vehicle_id", "time_step",
                       vector_to_array("probability")[1].alias("probability"),
                       F.col("prediction").cast("int").alias("prediction"),
                       F.to_timestamp("produced_at").alias("produced_at")))


# 4. Ecriture idempotente dans PostgreSQL : predictions + numero de lot dans UNE transaction
def write_batch(batch_df, batch_id):
    rows = [(r.event_id, r.vehicle_id, r.time_step, float(r.probability), r.prediction,
             MODEL_VERSION, r.produced_at) for r in batch_df.collect()]
    conn = psycopg2.connect(**PG)
    try:
        with conn, conn.cursor() as cur:
            cur.execute("SELECT 1 FROM committed_batches WHERE query_name = %s AND batch_id = %s",
                        (QUERY_NAME, batch_id))
            if cur.fetchone():
                print(f"Lot {batch_id} deja ecrit : ignore (reprise)")
                return
            if rows:
                execute_values(cur, """
                    INSERT INTO predictions (event_id, vehicle_id, time_step, probability,
                                             prediction, model_version, produced_at)
                    VALUES %s ON CONFLICT (event_id) DO NOTHING""", rows)
            cur.execute("INSERT INTO committed_batches (query_name, batch_id) VALUES (%s, %s)",
                        (QUERY_NAME, batch_id))
        alerts = sum(r[4] for r in rows)
        print(f"Lot {batch_id} : {len(rows)} predictions, {alerts} alertes")
    finally:
        conn.close()


query = (predictions.writeStream
         .foreachBatch(write_batch)
         .option("checkpointLocation", CHECKPOINT)
         .trigger(processingTime="5 seconds")
         .queryName(QUERY_NAME)
         .start())
query.awaitTermination()