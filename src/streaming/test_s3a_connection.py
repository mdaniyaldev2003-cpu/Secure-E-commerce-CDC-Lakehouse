import os
import uuid
from pyspark.sql import SparkSession

bucket = os.environ["S3_BUCKET_NAME"]

spark = (
    SparkSession.builder
    .appName("S3A-Connectivity-Test")
    .master("local[2]")
    .config("spark.driver.memory", "768m")
    .config("spark.executor.memory", "512m")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4")
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "com.amazonaws.auth.profile.ProfileCredentialsProvider"
    )
    .config(
        "spark.hadoop.fs.s3a.endpoint",
        "s3.ap-southeast-2.amazonaws.com"
    )
    .getOrCreate()
)

fs = None
test_path = None

try:
    spark.sparkContext.setLogLevel("WARN")

    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()

    Path = jvm.org.apache.hadoop.fs.Path
    FileSystem = jvm.org.apache.hadoop.fs.FileSystem

    gold_uri = f"s3a://{bucket}/secure-ecommerce/gold/"
    gold_path = Path(gold_uri)

    fs = FileSystem.get(gold_path.toUri(), conf)

    print("\n===== S3 READ TEST =====")

    folders = [
        item.getPath().getName()
        for item in fs.listStatus(gold_path)
    ]

    print("Gold folders:", folders)

    delta_log = Path(
        gold_uri + "order_facts/_delta_log"
    )

    if not fs.exists(delta_log):
        raise RuntimeError("Gold order_facts Delta log not found.")

    print("Existing Gold Delta verified.")

    print("\n===== S3 WRITE TEST =====")

    test_path = Path(
        f"s3a://{bucket}/secure-ecommerce/live/connection-test/"
        f"probe-{uuid.uuid4().hex}.txt"
    )

    output = fs.create(test_path, False)
    output.writeUTF("S3A connection successful")
    output.close()

    print("Temporary file written.")

    print("\n===== S3 READ-BACK TEST =====")

    input_stream = fs.open(test_path)
    message = input_stream.readUTF()
    input_stream.close()

    print("Read-back:", message)

    if message != "S3A connection successful":
        raise RuntimeError("Read-back verification failed.")

    print("\n===== S3 DELETE TEST =====")

    if not fs.delete(test_path, False):
        raise RuntimeError("Temporary file deletion failed.")

    print("Temporary file deleted.")
    print("\nS3A CONNECTIVITY TEST PASSED")

finally:
    if fs is not None and test_path is not None and fs.exists(test_path):
        fs.delete(test_path, False)

    spark.stop()