import boto3
import json
from pyspark.sql import SparkSession
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
import os


def get_secrets(secret_name="snowflake-creds", region="us-east-1"):
    client = boto3.client("secretsmanager", region_name=region)
    response = client.get_secret_value(SecretId=secret_name)
    return json.loads(response["SecretString"])

secrets = get_secrets()
SF_USER     = secrets["SNOWFLAKE_USER"]
SF_PASSWORD = secrets["SNOWFLAKE_PASSWORD"]
SF_ACCOUNT  = secrets["SNOWFLAKE_ACCOUNT"]
SF_WH       = secrets["SNOWFLAKE_WAREHOUSE"]
SF_DB       = secrets["SNOWFLAKE_DATABASE"]
SF_SCHEMA   = secrets["SNOWFLAKE_SCHEMA"]
QUEUE_URL   = secrets["SQS_QUEUE_URL"]

def receive_sqs_message():
    sqs = boto3.client('sqs', region_name='us-east-1')
    response = sqs.receive_message(
        QueueUrl=QUEUE_URL,
        MaxNumberOfMessages=1,
        WaitTimeSeconds=10       
    )
    messages = response.get('Messages', [])
    if not messages:
        print("No messages in queue. Exiting.")
        return None, None
    
    message     = messages[0]
    body        = json.loads(message['Body'])
    receipt     = message['ReceiptHandle']  
    print(f"Received message: {body}")
    return body, receipt

def delete_sqs_message(receipt_handle):
    sqs = boto3.client('sqs', region_name='us-east-1')
    sqs.delete_message(
        QueueUrl=QUEUE_URL,
        ReceiptHandle=receipt_handle
    )
    print("SQS message deleted after successful processing")

def process(body):
    bucket  = body['s3_bucket']
    s3_key  = body['s3_key']
    s3_path = f"s3://{bucket}/{s3_key}"
    print(f"Reading from S3: {s3_path}")

    spark = SparkSession.builder \
        .appName("WeatherETL") \
        .getOrCreate()

    df_spark = spark.read.csv(s3_path, header=True, inferSchema=True)
    df_spark.show()
    print(f"Row count: {df_spark.count()}")

    df_pandas = df_spark.toPandas()
    table_name = os.path.splitext(os.path.basename(s3_key))[0].upper()

    df_pandas["metadata"] = json.dumps({
        "table_name": table_name,
        "s3_path":    s3_path,
        "source":     body.get("source", "openweathermap_api")
    })

    conn = snowflake.connector.connect(
        user=SF_USER, password=SF_PASSWORD,
        account=SF_ACCOUNT, warehouse=SF_WH,
        database=SF_DB, schema=SF_SCHEMA
    )
    try:
        success, chunks, rows, output = write_pandas(
            conn=conn,
            df=df_pandas,
            table_name=table_name,
            auto_create_table=True
        )
        if not success:
            print("Snowflake load failed!", output)
        else:
            print(f"Loaded {rows} rows into Snowflake table: {table_name}")
    finally:
        conn.close()

if __name__ == "__main__":
    body, receipt = receive_sqs_message()
    
    if not body:
        exit(0)

    try:
        process(body)
        delete_sqs_message(receipt)
    except Exception as e:
        print(f"Job failed: {str(e)}")
        raise