from airflow.sdk import dag, task, timezone
from datetime import datetime
import os.path
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import get_current_context

@dag(
    dag_id="load_raw_patterns",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    max_active_runs=1,
    catchup=False
)
def load_raw_patterns():

    @task
    def check_file_patterns():
        raw_patterns = '/opt/airflow/data/raw/HI-Small_patterns.txt'
        try:
            size_bytes = os.path.getsize(raw_patterns)
        
            if size_bytes == 0:
                raise ValueError(f"Plik jest pusty (0 B): {raw_patterns}")
        
            size_mb = size_bytes / (1024 * 1024)
            print(f"Plik istnieje i ma {size_mb:.2f} MB")
        
            return raw_patterns
        
        except FileNotFoundError:
            print("Plik nie istnieje")
            raise
        
        except ValueError as e:
            print(f"Plik jest pusty: {e}")
            raise
    @task
    def load_patterns(file_path):
        print(f"Wczytuje dane z pliku: {file_path}")
        
        context = get_current_context()
        dag_run = context["dag_run"]
        batch_id = dag_run.run_id

        hook = PostgresHook(postgres_conn_id='warehouse_db')
        conn=hook.get_conn()
        cur=conn.cursor()
        
        source_file = os.path.basename(file_path)

        try:
            cur.execute("""
                        CREATE TEMP TABLE tmp_patterns (
                            line_number BIGSERIAL,
                            line_text TEXT
                            )
                        ON COMMIT DROP;
                        """
            )
            
            cur.execute("""
                    DELETE FROM raw.raw_patterns
                    WHERE source_file = %s;
                    """,
                    (source_file,)
            )
            with open(file_path, mode='r', encoding='utf-8') as f:
                for line_number, line in enumerate(f,start=1):
                    clean_line = line.rstrip("\r\n")

                    cur.execute("""
                            INSERT INTO tmp_patterns (line_number, line_text)
                            VALUES (%s, %s);
                        """, (line_number,clean_line))

            insert_sql = """
                        INSERT INTO raw.raw_patterns (
                        line_number,
                        line_text,
                        source_file,
                        batch_id,
                        loaded_at
                        )
                        SELECT
                            tmp_patterns.line_number,
                            tmp_patterns.line_text,
                            %s,
                            %s,
                            now()
                        FROM tmp_patterns;
                        """
            cur.execute(insert_sql, (source_file, batch_id))
            conn.commit()

        except Exception:
            conn.rollback()
            raise

        finally:
            cur.close()
            conn.close()

    patterns_file_path=check_file_patterns()
    load_patterns(patterns_file_path)    
    
load_raw_patterns()