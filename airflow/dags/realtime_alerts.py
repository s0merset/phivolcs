"""
PHIVOLCS Real-Time Earthquake Alert System - OPTIMIZED FOR SCALE
Handles large data volumes efficiently with partitioning and batching
"""
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, current_timestamp, when, count, window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.streaming import StreamingQueryException


print("\n" + "="*80)
print("🚨 PHIVOLCS REAL-TIME ALERT SYSTEM - OPTIMIZED VERSION")
print("="*80 + "\n")

# ============================================================================
# CONFIGURATION
# ============================================================================

# Create checkpoint directory
BASE_CHECKPOINT_DIR = os.path.join(os.path.dirname(__file__), "../checkpoints")
os.makedirs(BASE_CHECKPOINT_DIR, exist_ok=True)

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "earthquake-data"
CASSANDRA_HOST = "cassandra"
CASSANDRA_PORT = "9042"

# Alert thresholds
MAGNITUDE_CRITICAL = 5.0
MAGNITUDE_MODERATE = 4.5
DEPTH_SHALLOW = 30

# Performance tuning
BATCH_INTERVAL = "5 seconds"      # How often to process
MAX_OFFSETS_PER_TRIGGER = 1000    # Limit events per batch (prevent overwhelming)
SHUFFLE_PARTITIONS = 4             # Parallelism level

# ============================================================================
# SPARK SESSION WITH OPTIMIZATIONS
# ============================================================================

spark = SparkSession.builder \
    .appName("PHIVOLCSRealTimeAlerts_Optimized") \
    .config("spark.jars.packages", 
            "org.apache.spark:spark-sql-kafka-0-10_2.13:3.5.0,"
            "com.datastax.spark:spark-cassandra-connector_2.13:3.5.0") \
    .config("spark.cassandra.connection.host", CASSANDRA_HOST) \
    .config("spark.cassandra.connection.port", CASSANDRA_PORT) \
    .config("spark.sql.streaming.checkpointLocation", f"{BASE_CHECKPOINT_DIR}/default") \
    .config("spark.sql.shuffle.partitions", SHUFFLE_PARTITIONS) \
    .config("spark.streaming.kafka.maxRatePerPartition", "100") \
    .config("spark.sql.streaming.kafka.maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER) \
    .config("spark.driver.memory", "1g") \
    .config("spark.executor.memory", "1g") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# ============================================================================
# SCHEMA
# ============================================================================

schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("record_id", StringType(), True),
    StructField("date_time", StringType(), True),
    StructField("latitude", StringType(), True),
    StructField("longitude", StringType(), True),
    StructField("depth", StringType(), True),
    StructField("magnitude", StringType(), True),
    StructField("location", StringType(), True),
    StructField("source", StringType(), True),
    StructField("scraped_at", StringType(), True),
    StructField("dag_run_id", StringType(), True)
])

print("📋 Configuration:")
print(f"   Kafka Topic: {KAFKA_TOPIC}")
print(f"   Batch Interval: {BATCH_INTERVAL}")
print(f"   Max Events/Batch: {MAX_OFFSETS_PER_TRIGGER}")
print(f"   Shuffle Partitions: {SHUFFLE_PARTITIONS}")
print(f"   Alert Threshold: M≥{MAGNITUDE_CRITICAL}")
print(f"   Checkpoint Dir: {BASE_CHECKPOINT_DIR}")
print()

# ============================================================================
# READ FROM KAFKA WITH RATE LIMITING
# ============================================================================

try:
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER) \
        .load()
    
    print("✅ Connected to Kafka successfully")
    
except Exception as e:
    print(f"❌ Failed to connect to Kafka: {e}")
    sys.exit(1)

# ============================================================================
# PARSE AND TRANSFORM (WITH EARLY FILTERING)
# ============================================================================

# Parse JSON and convert types
parsed_df = kafka_df.select(
    from_json(col("value").cast("string"), schema).alias("data"),
    col("timestamp").alias("kafka_timestamp")
).select("data.*", "kafka_timestamp")

# Convert to proper types
from pyspark.sql.functions import when, col

# Use when to safely cast columns
events_df = parsed_df \
    .withColumn("event_timestamp", to_timestamp(col("timestamp"))) \
    .withColumn("magnitude_double", when(col("magnitude").rlike("^[0-9.]+$"), col("magnitude").cast("double")).otherwise(None)) \
    .withColumn("latitude_double", when(col("latitude").rlike("^[0-9.-]+$"), col("latitude").cast("double")).otherwise(None)) \
    .withColumn("longitude_double", when(col("longitude").rlike("^[0-9.-]+$"), col("longitude").cast("double")).otherwise(None)) \
    .withColumn("depth_double", when(col("depth").rlike("^[0-9.]+$"), col("depth").cast("double")).otherwise(None))

# EARLY FILTERING - discard non-critical events immediately
critical_df = events_df.filter(
    (col("magnitude_double") >= MAGNITUDE_CRITICAL) |
    ((col("magnitude_double") >= MAGNITUDE_MODERATE) & (col("depth_double") < DEPTH_SHALLOW))
)

# Add severity classification
critical_with_severity = critical_df.withColumn(
    "severity",
    when(col("magnitude_double") >= 6.0, "🔴 MAJOR")
    .when(col("magnitude_double") >= 5.5, "🟠 STRONG")
    .when(col("magnitude_double") >= 5.0, "🟡 MODERATE")
    .otherwise("🟢 MINOR")
).withColumn("alert_time", current_timestamp())

# ============================================================================
# OPTIMIZED ALERT PROCESSING
# ============================================================================

def process_alerts_optimized(batch_df, batch_id):
    """Process alerts in a distributed manner"""
    
    batch_count = batch_df.count()
    
    if batch_count == 0:
        return
    
    print(f"\n{'='*80}")
    print(f"🚨 BATCH #{batch_id} - {batch_count} CRITICAL EARTHQUAKE(S)")
    print(f"{'='*80}\n")
    
    if batch_count > 100:
        print(f"⚡ Large batch detected - using distributed processing")
        
        def process_partition(partition):
            alerts_processed = 0
            for row in partition:
                try:
                    print(f"  📱 Alert: M{row.magnitude_double} at {row.location}")
                    alerts_processed += 1
                except Exception as e:
                    print(f"  ⚠️ Error processing alert: {e}")
            return [alerts_processed]
        
        results = batch_df.rdd.mapPartitions(process_partition).collect()
        total_processed = sum(results)
        print(f"✅ Processed {total_processed} alerts across {len(results)} partitions")
    
    else:
        print(f"📊 Small batch - processing on driver")
        alerts = batch_df.collect()
        
        for idx, alert in enumerate(alerts, 1):
            try:
                print(f"\n{'─'*60}")
                print(f"ALERT #{idx}/{batch_count}")
                print(f"{'─'*60}")
                print(f"{alert.severity} M{alert.magnitude_double} - {alert.location}")
                print(f"Depth: {alert.depth_double}km | Time: {alert.date_time}")
                print(f"Coords: ({alert.latitude_double}, {alert.longitude_double})")
                
                send_notifications(alert)
                
            except Exception as e:
                print(f"⚠️ Error processing alert {idx}: {e}")
    
    # Write to Cassandra
    try:
        cassandra_df = batch_df.select(
            col("record_id").alias("event_id"),
            col("event_timestamp"),
            col("magnitude_double").alias("magnitude"),
            col("latitude_double").alias("latitude"),
            col("longitude_double").alias("longitude"),
            col("depth_double").alias("depth"),
            col("location"),
            col("alert_time"),
            col("severity")
        )
        
        cassandra_df.write \
            .format("org.apache.spark.sql.cassandra") \
            .options(table="critical_alerts", keyspace="earthquake") \
            .mode("append") \
            .save()
        
        print(f"\n💾 Stored {batch_count} alerts in Cassandra")
        
    except Exception as e:
        print(f"⚠️ Cassandra write error: {e}")
    
    print(f"\n📊 Batch Statistics:")
    batch_df.groupBy("severity").agg(count("*").alias("count")).show()
    print(f"{'='*80}\n")


def send_notifications(alert):
    """Send notifications for a single alert"""
    try:
        send_sms(alert)
        send_email(alert)
        send_telegram(alert)
        send_webhook(alert)
    except Exception as e:
        print(f"  ⚠️ Notification error: {e}")


def send_sms(alert):
    print(f"  📱 SMS Alert ready")
    pass


def send_email(alert):
    print(f"  📧 Email Alert ready")
    pass


def send_telegram(alert):
    print(f"  💬 Telegram Alert ready")
    pass


def send_webhook(alert):
    print(f"  🌐 Webhook ready")
    pass


# ============================================================================
# MONITORING QUERY
# ============================================================================

all_events_count = events_df \
    .groupBy(window(col("event_timestamp"), "1 minute")) \
    .agg(count("*").alias("total_events"))

monitoring_query = all_events_count.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .option("checkpointLocation", f"{BASE_CHECKPOINT_DIR}/monitoring") \
    .trigger(processingTime='1 minute') \
    .start()

# ============================================================================
# START MAIN ALERT STREAMING
# ============================================================================

print("🚀 Starting optimized streaming query...")
print(f"⏱️  Processing interval: {BATCH_INTERVAL}")
print(f"🎯 Max events per batch: {MAX_OFFSETS_PER_TRIGGER}")
print(f"📡 Listening to: {KAFKA_TOPIC}")
print()

alert_query = critical_with_severity.writeStream \
    .foreachBatch(process_alerts_optimized) \
    .option("checkpointLocation", f"{BASE_CHECKPOINT_DIR}/alerts") \
    .outputMode("append") \
    .trigger(processingTime=BATCH_INTERVAL) \
    .start()

print("✅ OPTIMIZED ALERT SYSTEM RUNNING!")
print("📊 Monitor at: http://localhost:8080")
print("🎯 Waiting for critical earthquakes...")
print("="*80 + "\n")

# Keep both queries running
try:
    alert_query.awaitTermination()  # Will block until terminated
except KeyboardInterrupt:
    print("\n\n⏹️  Stopping alert system...")
    try:
        if alert_query.isActive:
            alert_query.stop()  # Stop the alert query only if it's active
            print("✅ Stopped alert query cleanly.")
    except StreamingQueryException as e:
        print(f"⚠️ Error stopping alert query: {str(e)}")

    try:
        if monitoring_query.isActive:
            monitoring_query.stop()  # Stop the monitoring query only if it's active
            print("✅ Stopped monitoring query cleanly.")
    except StreamingQueryException as e:
        print(f"⚠️ Error stopping monitoring query: {str(e)}")
    
    print("✅ Stopped cleanly")
except StreamingQueryException as e:
    print(f"⚠️ Error during query execution: {str(e)}")


