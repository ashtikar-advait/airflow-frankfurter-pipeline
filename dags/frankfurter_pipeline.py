# B01: Import Block
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from airflow.providers.postgres.hooks.postgres import PostgresHook
import requests

# B02: Functions

## F01:Fetch data
def fetch_exchange_rates():
    url = "https://api.frankfurter.dev/v2/rates"

    params = {
        'base':'EUR',
        'quotes':'USD,INR,GBP'
    }

    response = requests.get(url,params = params)
    response.raise_for_status()

    data = response.json()

    return data

## F02: validate data
def validate_rates(ti):
    
    data = ti.xcom_pull(task_ids = 'fetch_exchange_rates')
    print("Received exchange rate records.")
    print(data)

    for record in data:
        if not all(key in record for key in ["date","base","quote","rate"]):
            raise ValueError("Missing required fields")
        if any(record[key] is None for key in ["date","base","quote","rate"]):
            raise ValueError("Null values found")
    return data

## F03: load data
def load_rates(ti):
    data = ti.xcom_pull(task_ids = "validate_rates")
    
    ### Defining postgres configuratin
    hook = PostgresHook(postgres_conn_id = 'my_postgres_conn')
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    #1. Creating table
    create_table_query = """
        CREATE TABLE IF NOT EXISTS public.raw_exchange_rates(
            date DATE,
            base VARCHAR(3),
            quote VARCHAR(3),
            rate NUMERIC
        );
    """
    cursor.execute(create_table_query)
    
    #2. Inserting data into table
    insert_query = """
        INSERT INTO public.raw_exchange_rates (date,base,quote,rate)
        VALUES (%s,%s,%s,%s);    
    """
    
    for record in data:
        cursor.execute(
            insert_query,
            (
                record["date"],
                record["base"],
                record["quote"],
                record["rate"]
            )
        )
    conn.commit()
    cursor.close()
    conn.close()

# B03: DAG Definition
with DAG (
    dag_id= 'frankfurter_pipeline',
    start_date = datetime(2026,12,2),
    schedule = "@daily",
    catchup = False
) as dag:
    extract_data = PythonOperator(task_id = "fetch_exchange_rates",
                                  python_callable = fetch_exchange_rates)
    validate = PythonOperator(task_id = 'validate_rates',
                               python_callable = validate_rates)
    load = PythonOperator(task_id = 'load_rates',
                          python_callable = load_rates)
    
    extract_data >> validate >> load