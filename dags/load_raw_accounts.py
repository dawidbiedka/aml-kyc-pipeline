from airflow.sdk import dag, task, timezone
from datetime import datetime
import os.path
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import get_current_context
@dag(
    dag_id = "load_raw_accounts",
    schedule=None,
    start_date = datetime(2025, 1, 1, tzinfo=timezone.utc),
    max_active_runs = 1
)
def load_raw_accounts():
    @task
    def check_file_accounts():
        raw_accounts = '/opt/airflow/data/raw/HI-Small_accounts.csv'
        try:
            size_bytes = os.path.getsize(raw_accounts)
            if size_bytes == 0:
                raise ValueError(f"Plik jest pusty (0 B): {raw_accounts}")
            size_mb = size_bytes / (1024*1024)
            print(f"Plik istnieje i ma {size_mb:.2f}MB")
            return raw_accounts
        except FileNotFoundError:
                print("Plik nie istnieje")
                raise
        except ValueError as e:
            print(f"Plik jest pusty: {e}")
            raise
    
    @task
    def load_accounts(file_path):
        print(f'Wczytuje dane z pliku: {file_path}')
        context = get_current_context()
        dag_run = context["dag_run"]
        batch_id = dag_run.run_id
        hook = PostgresHook(postgres_conn_id='warehouse_db')
        conn=hook.get_conn()
        cur=conn.cursor()
        source_file = os.path.basename(file_path)
        try:
            cur.execute("""
                                CREATE TEMP TABLE  tmp_accounts (
                                row_num BIGSERIAL,
                                bank_name TEXT,
                                bank_id TEXT,
                                account_number TEXT,
                                entity_id TEXT,
                                entity_name TEXT
                                )
                                ON COMMIT DROP;
                            """)
            copy_sql = """
                            COPY tmp_accounts (
                            bank_name,
                            bank_id,
                            account_number,
                            entity_id,
                            entity_name
                        )
                            FROM STDIN
                        WITH (
                            FORMAT CSV,
                            HEADER TRUE,
                            DELIMITER ','
                        );
                        """
            with open(file_path,'rb') as f:
                with cur.copy(copy_sql) as copy:
                    while chunk := f.read(65536):
                        copy.write(chunk)

            delete_old_records = """
                DELETE FROM raw.raw_accounts
                WHERE source_file = %s;
                """
            cur.execute(delete_old_records, (source_file,))
            insert_sql="""
                            INSERT INTO raw.raw_accounts (bank_name_raw  ,bank_id_raw  , account_number_raw  , entity_id_raw  , entity_name_raw, source_file, source_row_number, batch_id  ) SELECT bank_name,bank_id,account_number,entity_id,entity_name,%s,row_num, %s FROM tmp_accounts ORDER BY row_num;
                        """
            cur.execute(insert_sql, (source_file, batch_id))
            conn.commit()
            inserted_rows = cur.rowcount
            print(f"Zaladowano {inserted_rows} rekordow")
        except Exception:
            conn.rollback()
            raise
        finally:
            cur.close()
            conn.close()

    @task
    def validate_accounts(file_path):
        with open(file_path, 'r') as f:
            row_count = sum(1 for _ in f) - 1

        context = get_current_context()
        batch_id = context["dag_run"].run_id

        hook = PostgresHook(postgres_conn_id='warehouse_db')
        conn = hook.get_conn()
        cur = conn.cursor()
        source_file = os.path.basename(file_path)

        try:
            cur.execute("""
                SELECT
                    COUNT(*) FILTER (
                        WHERE source_file = %s
                    ) AS file_count,
                    COUNT(*) FILTER (
                        WHERE source_file = %s AND batch_id = %s
                    ) AS batch_count
                FROM raw.raw_accounts;
            """, (source_file, source_file, batch_id))

            file_count, batch_count = cur.fetchone()

            if batch_count != row_count:
                raise ValueError(
                    f"Walidacja batcha nieudana. "
                    f"CSV: {row_count}, batch: {batch_count}"
                )

            if file_count != batch_count:
                raise ValueError(
                    f"Wykryto rekordy spoza aktualnego batcha. "
                    f"Plik: {file_count}, batch: {batch_count}"
                )

            print(
                f"Walidacja poprawna: {batch_count} rekordow "
                f"dla batch_id={batch_id}"
            )

        finally:
            cur.close()
            conn.close()
    accounts_file_path = check_file_accounts()
    load_task = load_accounts(accounts_file_path)
    validate_task = validate_accounts(accounts_file_path)
    load_task >> validate_task
load_raw_accounts()
 


        