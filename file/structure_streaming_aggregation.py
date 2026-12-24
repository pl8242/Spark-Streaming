from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StringType, IntegerType

# 1. Структура входящих JSON-сообщений
schema = StructType().add("id", IntegerType()).add("action", StringType())

# 2. Создание Spark-сессии
spark = (
    SparkSession.builder.appName("SparkStreamingAggregation")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 3. Чтение потока сообщений из Kafka
input_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "netology-spark")
    .option("startingOffsets", "latest")
    .load()
)

# 4. Разбор JSON
json_stream = input_stream.select(
    col("timestamp").cast("string"),
    from_json(col("value").cast("string"), schema).alias("parsed_value"),
)

# 5. Выделение необходимых полей
clean_data = json_stream.select(
    col("timestamp"),
    col("parsed_value.id").alias("id"),
    col("parsed_value.action").alias("action"),
)

# 6. Агрегация: количество событий каждого пользователя
stat_stream = clean_data.groupBy("id").count()

# 7. Вывод накопленного результата в консоль
query = (
    stat_stream.orderBy("id")
    .writeStream.format("console")
    .outputMode("complete")
    .option("truncate", False)
    .trigger(processingTime="10 seconds")
    .start()
)

# 8. Работа до ручной остановки
query.awaitTermination()
