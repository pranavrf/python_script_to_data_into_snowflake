import requests
import os
import json
from dotenv import load_dotenv
import pandas as pd
from datetime import datetime, timezone
import boto3
load_dotenv()

QUEUE_URL = os.getenv('SQS_QUEUE_URL')
API_key = os.getenv('API_KEY')
city = ["Hyderabad", "Mumbai", "Bengaluru", "Delhi"]

def fetch_data(city_name):
    url = f"https://api.openweathermap.org/data/2.5/weather?q={city_name}&appid={API_key}"
    params = {"units" : "metric"}
    response = requests.get(url, params=params, timeout=10)
    response.raise_for_status()
    data = response.json()
    description = data["weather"][0]["description"]
    temp = data["main"]["temp"]
    pressure = data["main"]["pressure"]
    humidity = data["main"]["humidity"]
    date_time = data["dt"]
    return [city_name, temp, pressure, humidity, description, date_time]

def create_csv():
    dt = datetime.now(timezone.utc)
    formatted = dt.strftime("%Y%m%d%H%M%S")
    final_rows = []
    for city_name in city:
        row = fetch_data(city_name)
        final_rows.append(row)
    print("Data_fetch_successfully")
    col_names = ["city_name", "temperature", "pressure", "humidity", "description", "date_time"]
    df = pd.DataFrame(final_rows, columns=col_names)
    df["ingested_at"] = dt
    csv_filename = f'weather_data_{formatted}.csv'
    df.to_csv(csv_filename, index=False)
    return csv_filename

def upload_to_s3(csv_filename):
    bucket_name = 's3-sf-practise'
    s3_object_name = f'csv_files/{csv_filename}'
    s3 = boto3.client('s3')
    try:
        s3.upload_file(csv_filename, bucket_name, s3_object_name)
        print(f"Uploaded to S3: s3://{bucket_name}/{s3_object_name}") 
    except Exception as e:
        print(f"Error uploading file: {e}")
        raise
    return bucket_name, s3_object_name

def notify_sqs(bucket_name, s3_object_name):
    sqs = boto3.client('sqs', region_name = 'us-east-1')
    message = {
        "s3_bucket": bucket_name,
        "s3_key": s3_object_name,          
        "source": "openweathermap_api",
        "timestamp": datetime.now(timezone.utc).isoformat()
    }
    sqs.send_message(
        QueueUrl = QUEUE_URL,
        MessageBody = json.dumps(message)
    )
    print(f"SQS message sent for key: {s3_object_name}")

if __name__ == "__main__":
    csv_filename = create_csv()
    bucket_name, s3_object_name = upload_to_s3(csv_filename)
    notify_sqs(bucket_name, s3_object_name)




    


    
