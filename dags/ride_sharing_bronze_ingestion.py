from datetime import datetime, timedelta
import json
import os
import uuid
import psycopg2
from psycopg2.extras import execute_values
import requests

from airflow import DAG
from airflow.operators.python import PythonOperator

SUPABASE_DB_URI = os.getenv("SUPABASE_DB_URI")
ERP_API_URL = os.getenv("ERP_API_URL", "http://erp-api:8000/api/v1/settlements")
ERP_API_KEY = os.getenv("ERP_API_KEY", "fin_erp_secret_key_2026")
WEATHER_API_URL = (
    "https://api.open-meteo.com/v1/forecast"
    "?latitude=23.7806&longitude=90.4071"
    "&hourly=temperature_2m,relative_humidity_2m,precipitation,rain,wind_speed_10m"
    "&past_days=31&forecast_days=1&timezone=Asia%2FDhaka"
)

default_args = {
    "owner": "arunim_karmakar",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


def get_pg_conn():
    return psycopg2.connect(SUPABASE_DB_URI)


def init_bronze_tables(**context):
    """Creates schemas, raw tables, and ingestion audit log in Supabase."""
    ddl = """
    CREATE SCHEMA IF NOT EXISTS ride_bronze;
    CREATE SCHEMA IF NOT EXISTS ride_silver;
    CREATE SCHEMA IF NOT EXISTS ride_gold;

    CREATE TABLE IF NOT EXISTS ride_bronze.ingestion_audit_log (
        batch_id VARCHAR(64),
        source_name VARCHAR(100),
        target_table VARCHAR(100),
        rows_loaded INTEGER,
        status VARCHAR(30),
        ingested_at TIMESTAMPTZ DEFAULT NOW()
    );

    CREATE TABLE IF NOT EXISTS ride_bronze.raw_oltp_drivers (
        driver_id TEXT,
        driver_name TEXT,
        phone TEXT,
        vehicle_type TEXT,
        assigned_zone TEXT,
        rating TEXT,
        account_status TEXT,
        credit_limit TEXT,
        device_id TEXT,
        app_build_version TEXT,
        is_kyc_biometric_verified TEXT,
        onboarded_at TEXT,
        updated_at TEXT,
        _batch_id VARCHAR(64),
        _ingested_at TIMESTAMPTZ
    );

    CREATE TABLE IF NOT EXISTS ride_bronze.raw_oltp_riders (
        rider_id TEXT,
        rider_name TEXT,
        membership_tier TEXT,
        os_platform TEXT,
        home_area_label TEXT,
        signup_at TEXT,
        _batch_id VARCHAR(64),
        _ingested_at TIMESTAMPTZ
    );

    CREATE TABLE IF NOT EXISTS ride_bronze.raw_oltp_rides (
        ride_id TEXT,
        rider_id TEXT,
        driver_id TEXT,
        pickup_zone_id TEXT,
        dropoff_zone_id TEXT,
        vehicle_type TEXT,
        ride_status TEXT,
        distance_km TEXT,
        duration_minutes TEXT,
        base_fare TEXT,
        surge_multiplier TEXT,
        promo_discount TEXT,
        tips TEXT,
        total_fare TEXT,
        platform_commission TEXT,
        driver_net_earning TEXT,
        payment_method TEXT,
        transaction_id TEXT,
        pickup_lat TEXT,
        pickup_lon TEXT,
        dispatch_engine_version TEXT,
        trace_correlation_id TEXT,
        requested_at TEXT,
        completed_at TEXT,
        updated_at TEXT,
        _batch_id VARCHAR(64),
        _ingested_at TIMESTAMPTZ
    );

    CREATE TABLE IF NOT EXISTS ride_bronze.raw_erp_settlements (
        settlement_id TEXT,
        transaction_id TEXT,
        ride_id TEXT,
        driver_id TEXT,
        gateway_provider TEXT,
        settlement_date TEXT,
        reported_gross_amount TEXT,
        gateway_processing_fee TEXT,
        net_merchant_credit TEXT,
        erp_journal_status TEXT,
        reconciled_by TEXT,
        internal_batch_code TEXT,
        raw_xml_ref_id TEXT,
        debug_note TEXT,
        updated_at TEXT,
        raw_payload JSONB,
        _batch_id VARCHAR(64),
        _ingested_at TIMESTAMPTZ
    );

    CREATE TABLE IF NOT EXISTS ride_bronze.raw_weather_hourly (
        weather_timestamp TEXT,
        temperature_2m TEXT,
        relative_humidity_2m TEXT,
        precipitation TEXT,
        rain TEXT,
        wind_speed_10m TEXT,
        _batch_id VARCHAR(64),
        _ingested_at TIMESTAMPTZ
    );
    """
    conn = get_pg_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(ddl)
        conn.commit()
    finally:
        conn.close()


def ingest_oltp_to_bronze(**context):
    """Extracts raw OLTP tables from app_oltp into ride_bronze as untyped text."""
    batch_id = f"oltp_{context['run_id']}_{uuid.uuid4().hex[:6]}"
    ingested_at = datetime.utcnow()
    conn = get_pg_conn()

    tables = [
        ("app_oltp.drivers", "ride_bronze.raw_oltp_drivers"),
        ("app_oltp.riders", "ride_bronze.raw_oltp_riders"),
        ("app_oltp.rides", "ride_bronze.raw_oltp_rides"),
    ]

    try:
        with conn.cursor() as cur:
            for src_tbl, tgt_tbl in tables:
                cur.execute(f"TRUNCATE TABLE {tgt_tbl};")
                cur.execute(f"SELECT * FROM {src_tbl};")
                rows = cur.fetchall()
                col_names = [desc[0] for desc in cur.description] + ["_batch_id", "_ingested_at"]

                enriched_rows = [
                    tuple(str(val) if val is not None else None for val in row) + (batch_id, ingested_at)
                    for row in rows
                ]

                insert_sql = f"INSERT INTO {tgt_tbl} ({', '.join(col_names)}) VALUES %s"
                execute_values(cur, insert_sql, enriched_rows, page_size=1000)

                cur.execute(
                    """
                    INSERT INTO ride_bronze.ingestion_audit_log
                    (batch_id, source_name, target_table, rows_loaded, status)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (batch_id, "supabase_app_oltp", tgt_tbl, len(enriched_rows), "SUCCESS"),
                )
        conn.commit()
        print(f"OLTP ingestion completed. Batch: {batch_id}")
    finally:
        conn.close()


def ingest_erp_api_to_bronze(**context):
    """Paginates through Finance ERP REST API with X-API-Key and loads raw JSON + flattened fields."""
    batch_id = f"erp_{context['run_id']}_{uuid.uuid4().hex[:6]}"
    ingested_at = datetime.utcnow()
    headers = {"X-API-Key": ERP_API_KEY}

    all_records = []
    page = 1
    limit = 500

    while True:
        resp = requests.get(
            ERP_API_URL,
            params={"page": page, "limit": limit},
            headers=headers,
            timeout=30,
        )
        resp.raise_for_status()
        payload = resp.json()
        records = payload.get("data", [])
        all_records.extend(records)

        if not payload.get("has_more", False):
            break
        page += 1

    rows_to_insert = []
    for rec in all_records:
        ledger = rec.get("ledger_amounts") or {}
        rows_to_insert.append(
            (
                str(rec.get("settlement_id")) if rec.get("settlement_id") is not None else None,
                str(rec.get("transaction_id")) if rec.get("transaction_id") is not None else None,
                str(rec.get("ride_id")) if rec.get("ride_id") is not None else None,
                str(rec.get("driver_id")) if rec.get("driver_id") is not None else None,
                str(rec.get("gateway_provider")) if rec.get("gateway_provider") is not None else None,
                str(rec.get("settlement_date")) if rec.get("settlement_date") is not None else None,
                str(ledger.get("reported_gross_amount")) if ledger.get("reported_gross_amount") is not None else None,
                str(ledger.get("gateway_processing_fee")) if ledger.get("gateway_processing_fee") is not None else None,
                str(ledger.get("net_merchant_credit")) if ledger.get("net_merchant_credit") is not None else None,
                str(rec.get("erp_journal_status")) if rec.get("erp_journal_status") is not None else None,
                str(rec.get("reconciled_by")) if rec.get("reconciled_by") is not None else None,
                str(rec.get("internal_batch_code")) if rec.get("internal_batch_code") is not None else None,
                str(rec.get("raw_xml_ref_id")) if rec.get("raw_xml_ref_id") is not None else None,
                str(rec.get("debug_note")) if rec.get("debug_note") is not None else None,
                str(rec.get("updated_at")) if rec.get("updated_at") is not None else None,
                json.dumps(rec),
                batch_id,
                ingested_at,
            )
        )

    conn = get_pg_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE ride_bronze.raw_erp_settlements;")
            insert_sql = """
                INSERT INTO ride_bronze.raw_erp_settlements (
                    settlement_id, transaction_id, ride_id, driver_id, gateway_provider,
                    settlement_date, reported_gross_amount, gateway_processing_fee,
                    net_merchant_credit, erp_journal_status, reconciled_by,
                    internal_batch_code, raw_xml_ref_id, debug_note, updated_at,
                    raw_payload, _batch_id, _ingested_at
                ) VALUES %s
            """
            execute_values(cur, insert_sql, rows_to_insert, page_size=1000)

            cur.execute(
                """
                INSERT INTO ride_bronze.ingestion_audit_log
                (batch_id, source_name, target_table, rows_loaded, status)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (batch_id, "finance_erp_rest_api", "ride_bronze.raw_erp_settlements", len(rows_to_insert), "SUCCESS"),
            )
        conn.commit()
        print(f"ERP API ingestion completed: {len(rows_to_insert)} rows across {page} pages.")
    finally:
        conn.close()


def ingest_weather_api_to_bronze(**context):
    """Fetches live hourly Dhaka weather from Open-Meteo REST API into ride_bronze."""
    batch_id = f"weather_{context['run_id']}_{uuid.uuid4().hex[:6]}"
    ingested_at = datetime.utcnow()

    resp = requests.get(WEATHER_API_URL, timeout=30)
    resp.raise_for_status()
    hourly = resp.json().get("hourly", {})

    times = hourly.get("time", [])
    temps = hourly.get("temperature_2m", [])
    humidities = hourly.get("relative_humidity_2m", [])
    precips = hourly.get("precipitation", [])
    rains = hourly.get("rain", [])
    winds = hourly.get("wind_speed_10m", [])

    rows_to_insert = []
    for i in range(len(times)):
        rows_to_insert.append(
            (
                str(times[i]) if times[i] is not None else None,
                str(temps[i]) if i < len(temps) and temps[i] is not None else None,
                str(humidities[i]) if i < len(humidities) and humidities[i] is not None else None,
                str(precips[i]) if i < len(precips) and precips[i] is not None else None,
                str(rains[i]) if i < len(rains) and rains[i] is not None else None,
                str(winds[i]) if i < len(winds) and winds[i] is not None else None,
                batch_id,
                ingested_at,
            )
        )

    conn = get_pg_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE ride_bronze.raw_weather_hourly;")
            insert_sql = """
                INSERT INTO ride_bronze.raw_weather_hourly (
                    weather_timestamp, temperature_2m, relative_humidity_2m,
                    precipitation, rain, wind_speed_10m, _batch_id, _ingested_at
                ) VALUES %s
            """
            execute_values(cur, insert_sql, rows_to_insert, page_size=1000)

            cur.execute(
                """
                INSERT INTO ride_bronze.ingestion_audit_log
                (batch_id, source_name, target_table, rows_loaded, status)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (batch_id, "open_meteo_rest_api", "ride_bronze.raw_weather_hourly", len(rows_to_insert), "SUCCESS"),
            )
        conn.commit()
        print(f"Weather API ingestion completed: {len(rows_to_insert)} hourly rows.")
    finally:
        conn.close()


with DAG(
    dag_id="ride_sharing_bronze_ingestion",
    default_args=default_args,
    description="Ingests OLTP Postgres, Finance ERP REST API, and Open-Meteo Weather API into ride_bronze",
    schedule_interval="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["ride_sharing", "bronze", "ingestion"],
) as dag:

    t_init_bronze = PythonOperator(
        task_id="init_bronze_schemas_and_tables",
        python_callable=init_bronze_tables,
    )

    t_ingest_oltp = PythonOperator(
        task_id="ingest_oltp_to_bronze",
        python_callable=ingest_oltp_to_bronze,
    )

    t_ingest_erp = PythonOperator(
        task_id="ingest_erp_api_to_bronze",
        python_callable=ingest_erp_api_to_bronze,
    )

    t_ingest_weather = PythonOperator(
        task_id="ingest_weather_api_to_bronze",
        python_callable=ingest_weather_api_to_bronze,
    )

    t_init_bronze >> [t_ingest_oltp, t_ingest_erp, t_ingest_weather]