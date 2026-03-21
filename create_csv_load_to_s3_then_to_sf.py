import requests
import os
from dotenv import load_dotenv
import pandas as pd
from datetime import datetime, timezone
import boto3
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
from io import StringIO
load_dotenv()

conn = snowflake.connector.connect(
    user=os.getenv('SNOWFLAKE_USER'),
    password=os.getenv('SNOWFLAKE_PASSWORD'),
    account=os.getenv('SNOWFLAKE_ACCOUNT'),
    warehouse=os.getenv('SNOWFLAKE_WAREHOUSE'),
    database=os.getenv('SNOWFLAKE_DATABASE'),
    schema=os.getenv('SNOWFLAKE_SCHEMA')
)

API_key = os.getenv('API_KEY')
city = ["Hyderabad", "Mumbai", "Bengaluru", "Delhi"]
final_rows = []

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
    for city_name in city:
        row = fetch_data(city_name)
        final_rows.append(row)
    print("Data_fetch_successfully")
    col_names = ["city_name", "temperature", "pressure", "humidity", "description", "date_time"]
    df = pd.DataFrame(final_rows, columns=col_names)
    csv_filename = f'weather_data_{formatted}.csv'
    df.to_csv(csv_filename, index=False)
    return csv_filename

def upload_to_s3_then_sf(csv_filename):
    bucket_name = 's3-sf-practise'
    s3_object_name = f'csv_files/{csv_filename}'
    s3 = boto3.client('s3')
    try:
        s3.upload_file(csv_filename, bucket_name, s3_object_name) 
    except Exception as e:
        print(f"Error uploading file: {e}")

    response = s3.get_object(Bucket=bucket_name, Key=s3_object_name)
    csv_content = response['Body'].read().decode('utf-8')
    df = pd.read_csv(StringIO(csv_content)) 
    table_name = os.path.splitext(os.path.basename(csv_filename))[0].upper()

    success, chunks, rows, output = write_pandas(
        conn=conn,
        df=df,
        table_name=table_name,   
        auto_create_table=True        
    )
    if not success:
        print("Load failed!", output)
    else:
        print(f"Loaded {rows} rows")  

    conn.close()

if __name__ == "__main__":
    name = create_csv()
    upload_to_s3_then_sf(name)



    


    
