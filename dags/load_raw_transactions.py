from airflow.sdk import dag, task, timezone
from datetime import datetime
import os.path
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import get_current_context

@dag(
    dag_id="load_raw_transactions",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    max_active_runs=1,
    catchup=False
)
def load_raw_transactions():

    @task
    def check_file_transactions():
        raw_transactions = '/opt/airflow/data/raw/HI-Small_Trans.csv'

        try:
            size_bytes = os.path.getsize(raw_transactions)

            if size_bytes == 0:
                raise ValueError(f"Plik jest pusty (0 B): {raw_transactions}")

            size_mb = size_bytes / (1024 * 1024)
            print(f"Plik istnieje i ma {size_mb:.2f} MB")

            return raw_transactions

        except FileNotFoundError:
            print("Plik nie istnieje")
            raise

        except ValueError as e:
            print(f"Plik jest pusty: {e}")
            raise

    @task
    def load_transactions(file_path):
        print(f"Wczytuje dane z pliku: {file_path}")

        context = get_current_context()
        dag_run = context["dag_run"]
        batch_id = dag_run.run_id
        hook = PostgresHook(postgres_conn_id='warehouse_db')
        conn=hook.get_conn()
        cur=conn.cursor()

        source_file = os.path.basename(file_path)
        try:
            cur.execute(
                """
                CREATE TEMP TABLE tmp_transactions (
                    row_num BIGSERIAL,
                    timestamp_raw TEXT,
                    from_bank_raw TEXT,
                    from_account_raw TEXT,
                    to_bank_raw TEXT,
                    to_account_raw TEXT,
                    amount_received_raw TEXT,
                    receiving_currency_raw TEXT,
                    amount_paid_raw TEXT,
                    payment_currency_raw TEXT,
                    payment_format_raw TEXT,
                    is_laundering_raw TEXT
                )
                ON COMMIT DROP;
                """
            )
            copy_sql = """
                    COPY tmp_transactions (
                    timestamp_raw,
                    from_bank_raw,
                    from_account_raw,
                    to_bank_raw,
                    to_account_raw,
                    amount_received_raw,
                    receiving_currency_raw,
                    amount_paid_raw,
                    payment_currency_raw,
                    payment_format_raw,
                    is_laundering_raw
                )
                FROM STDIN
                WITH (
                    FORMAT CSV,
                    HEADER TRUE,
                    DELIMITER ','
                );
            """
            with open(file_path, 'rb') as f:
                with cur.copy(copy_sql) as copy:
                    while chunk := f.read(65536):
                        copy.write(chunk)
            cur.execute(
                """
                DELETE FROM raw.raw_transactions
                WHERE source_file = %s;
                """,
                (source_file,)
            )
            insert_sql = """
                INSERT INTO raw.raw_transactions (
                    timestamp_raw,
                    from_bank_raw,
                    from_account_raw,
                    to_bank_raw,
                    to_account_raw,
                    amount_received_raw,
                    receiving_currency_raw,
                    amount_paid_raw,
                    payment_currency_raw,
                    payment_format_raw,
                    is_laundering_raw,
                    source_file,
                    source_row_number,
                    batch_id
                )
                SELECT
                    timestamp_raw,
                    from_bank_raw,
                    from_account_raw,
                    to_bank_raw,
                    to_account_raw,
                    amount_received_raw,
                    receiving_currency_raw,
                    amount_paid_raw,
                    payment_currency_raw,
                    payment_format_raw,
                    is_laundering_raw,
                    %s,
                    row_num,
                    %s
                FROM tmp_transactions
                ORDER BY row_num;
            """
            cur.execute(insert_sql, (source_file, batch_id))
            inserted_rows = cur.rowcount
            conn.commit()
            print(f"Zaladowano {inserted_rows} rekordow do raw.raw_transactions")
        except Exception:
            conn.rollback()
            raise
        finally:
            cur.close()
            conn.close()
    @task
    def validate_transactions(file_path):
        print(f"Walidacja danych z pliku: {file_path}")
        with open(file_path, 'r', encoding='utf-8') as f:
            file_count = sum(1 for _ in f) - 1
        context = get_current_context()
        batch_id = context["dag_run"].run_id
        source_file = os.path.basename(file_path)
        hook = PostgresHook(postgres_conn_id='warehouse_db')
        conn=hook.get_conn()
        cur=conn.cursor()
        try:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM raw.raw_transactions
                WHERE source_file = %s
                AND batch_id = %s;
                """,
                (source_file, batch_id)
            )
            batch_count = cur.fetchone()[0]
            print(f"Liczba rekordów w pliku: {file_count}")
            print(f"Liczba rekordów w batchu: {batch_count}")

            if file_count != batch_count:
                raise ValueError(
                    f"Niezgodna liczba rekordów! "
                    f"Plik: {file_count}, baza: {batch_count}"
                )
            print("Walidacja zakończona pomyślnie.")
        finally:
            cur.close()
            conn.close()
    transactions_file_path = check_file_transactions()
    load_task = load_transactions(transactions_file_path)
    validate_task = validate_transactions(transactions_file_path)
    load_task >> validate_task
load_raw_transactions()
