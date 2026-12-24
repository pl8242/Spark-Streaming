from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StringType, IntegerType

# 1. Структура входящих JSON-сообщений
schema = StructType().add("id", IntegerType()).add("action", StringType())

# 2. Структура статического справочника
users_schema = (
    StructType()
    .add("id", IntegerType())
    .add("user_name", StringType())
    .add("user_age", IntegerType())
)

# 3. Создание Spark-сессии
spark = SparkSession.builder.appName("SparkStreamingKafka").getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 4. Чтение потока сообщений из Kafka
input_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "netology-spark")
    .option("startingOffsets", "latest")
    .load()
)

# 5. Разбор JSON
json_stream = input_stream.select(
    col("timestamp").cast("string"),
    from_json(col("value").cast("string"), schema).alias("parsed_value"),
)

# 6. Выделение необходимых полей
clean_data = json_stream.select(
    col("timestamp"),
    col("parsed_value.id").alias("id"),
    col("parsed_value.action").alias("action"),
)

# 7. Статический справочник пользователей
users_data = [(1, "Jimmy", 18), (2, "Hank", 48), (3, "Johnny", 9), (4, "Erle", 40)]

users = spark.createDataFrame(data=users_data, schema=users_schema)

# 8. JOIN: поток + статический справочник
join_stream = clean_data.join(users, clean_data.id == users.id, "left_outer").select(
    clean_data.timestamp,
    clean_data.id,
    users.user_name,
    users.user_age,
    clean_data.action,
)

# 9. Вывод результата в консоль
query = (
    join_stream.writeStream.format("console")
    .outputMode("append")
    .option("truncate", False)
    .option("numRows", 30)
    .trigger(processingTime="10 seconds")
    .start()
)

# 10. Работа до ручной остановки
query.awaitTermination()
