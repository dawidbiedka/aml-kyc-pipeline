from airflow.sdk import dag, task, timezone
from datetime import datetime
import os.path
from airflow.providers.postgres.hooks.postgres import PostgresHook
@dag(
    dag_id = "load_raw_accounts",
    schedule=None,
    start_date = datetime(2025, 1, 1, tzinfo=timezone.utc)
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
                            INSERT INTO raw.raw_accounts (bank_name_raw  ,bank_id_raw  , account_number_raw  , entity_id_raw  , entity_name_raw, source_file, source_row_number  ) SELECT bank_name,bank_id,account_number,entity_id,entity_name,%s,row_num FROM tmp_accounts ORDER BY row_num;
                        """
            cur.execute(insert_sql, (source_file,))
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
        with open(file_path ,'r') as f:
            row_count = 0
            for line in f:
                row_count += 1
        row_count -= 1
        hook = PostgresHook(postgres_conn_id='warehouse_db')
        conn=hook.get_conn()
        cur=conn.cursor()
        source_file = os.path.basename(file_path)
        try:
            cur.execute("SELECT COUNT(*) FROM raw.raw_accounts WHERE source_file = %s;", (source_file,))
            count = cur.fetchone()[0]
            if count != row_count:
                raise ValueError(f'Walidacja nieudana. CSV: {row_count}, PostgreSQL: {count}')
            print(f'Walidacja poprawna: {count} rekordow')
        finally:
            cur.close()
            conn.close()
    accounts_file_path = check_file_accounts()
    load_task = load_accounts(accounts_file_path)
    validate_task = validate_accounts(accounts_file_path)
    load_task >> validate_task
load_raw_accounts()
 


        