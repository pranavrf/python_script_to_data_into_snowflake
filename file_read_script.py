import os
from dotenv import load_dotenv
import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

load_dotenv()  

conn = snowflake.connector.connect(
    user=os.getenv('SNOWFLAKE_USER'),
    password=os.getenv('SNOWFLAKE_PASSWORD'),
    account=os.getenv('SNOWFLAKE_ACCOUNT'),
    warehouse=os.getenv('SNOWFLAKE_WAREHOUSE'),
    database=os.getenv('SNOWFLAKE_DATABASE'),
    schema=os.getenv('SNOWFLAKE_SCHEMA')
)

READERS = {
    ".csv":     lambda f: pd.read_csv(f),
    ".parquet": lambda f: pd.read_parquet(f),
    ".xlsx":    lambda f: pd.read_excel(f, engine="openpyxl"),
    ".xls":     lambda f: pd.read_excel(f, engine="xlrd"),
    ".json":    lambda f: pd.read_json(f, lines=True),
}

dtype_map = {
    "int64":   "NUMBER",
    "float64": "FLOAT",
    "bool":    "BOOLEAN",
    "object":  "VARCHAR",
    "datetime64[ns]": "TIMESTAMP_NTZ",
}

def read_file(file_path):
    ext = os.path.splitext(file_path)[-1].lower()
    if ext not in READERS:
        raise ValueError(f"Unsupported file format: {ext}")
    return READERS[ext](file_path)

def ensure_table_exists(cursor, table_name: str, df):
    cols = []
    for col, dtype in df.dtypes.items():
        sf_type = dtype_map.get(str(dtype), "VARCHAR")
        safe_col = col.upper().replace(" ", "_")
        cols.append(f'"{safe_col}" {sf_type}')

    col_defs = ", ".join(cols)
    ddl = f'CREATE TABLE IF NOT EXISTS {table_name} ({col_defs})'
    cursor.execute(ddl)
    print(f"Table '{table_name}' ready (created or already existed)")


def load_file_to_snowflake(file_path):
    ext = os.path.splitext(file_path)[-1].lower()
    if ext not in READERS:
        raise ValueError(f"Unsupported format: {ext}")

    df = read_file(file_path)
    df.columns = [c.upper().replace(" ", "_") for c in df.columns]

    table_name = os.path.splitext(os.path.basename(file_path))[0].upper().replace("-", "_")

    cursor = conn.cursor()
    ensure_table_exists(cursor, table_name, df)
    write_pandas(conn=conn, df=df, table_name=table_name, auto_create_table=False)
    cursor.close()

if __name__ == "__main__":
    files_to_load = [
        "https://raw.githubusercontent.com/KeithGalli/complete-pandas-tutorial/refs/heads/master/data/bios.csv"
    ]
    for f in files_to_load:
        load_file_to_snowflake(f)
