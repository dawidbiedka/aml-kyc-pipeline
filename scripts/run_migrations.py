import os
import psycopg2
from pathlib import Path
from contextlib import closing
import re
import hashlib

MIGRATION_LOCK_ID = 8675309
MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "sql" / "migrations"

if not MIGRATIONS_DIR.is_dir():
    raise FileNotFoundError("Katalog migracji nie istnieje")

migration_files = sorted(MIGRATIONS_DIR.glob("*.sql"))

if not migration_files:
    raise ValueError("Brak plików migracji SQL")

for migration_file in migration_files:
    if not re.fullmatch(r"\d{3}_[a-z0-9_]+\.sql", migration_file.name):
        raise ValueError("Niepoprawna nazwa")
versions = [migration_file.name.split("_")[0] for migration_file in migration_files]
unique_versions = set(versions)

if len(versions) != len(unique_versions):
    raise ValueError("Wykryto powtarzajace sie numery migracji")
        
conn_uri = os.getenv("AIRFLOW_CONN_WAREHOUSE_DB")

if conn_uri is None:
    raise ValueError("Brak zmiennej AIRFLOW_CONN_WAREHOUSE_DB")

with closing(psycopg2.connect(conn_uri)) as conn:
    with conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT pg_try_advisory_lock(%s);",
                (MIGRATION_LOCK_ID,)
            )
            lock_acquired = cur.fetchone()[0]

    if not lock_acquired:
        raise RuntimeError(
            "Inny proces wykonuje obecnie migracje bazy danych"
        )
    with conn:
        with conn.cursor() as cur:
            cur.execute(
                        """
                        SELECT version, filename, checksum FROM public.schema_migrations;
                        """
                        )
            result = cur.fetchall()
            print(result)

    applied_migrations={row[0]: (row[1], row[2]) for row in result}

    available_versions = {migration_file.name.split("_")[0] for migration_file in migration_files}

    missing_files = set(applied_migrations.keys()) - available_versions

    if missing_files:
        raise ValueError(f"Brakuje plików dla wykonanych migracji: {sorted(missing_files)}")

    for migration_file in migration_files:
        version = migration_file.name.split("_")[0]
        sql = migration_file.read_text(encoding="utf-8")
        checksum = hashlib.sha256(sql.encode("utf-8")).hexdigest()
        if version in applied_migrations:
            stored_filename, stored_checksum = applied_migrations[version]

            if stored_filename != migration_file.name:
                raise ValueError(
                    f"Nazwa migracji {version} ulegla zmianie:"
                    f" {stored_filename} != {migration_file.name}"
                )
            
            if stored_checksum is None:
                with conn:
                    with conn.cursor() as cur:
                        cur.execute(
                                """
                                    UPDATE public.schema_migrations SET checksum = %s WHERE version = %s;
                                """,
                            (checksum, version),
                        )

                        if cur.rowcount != 1:
                            raise ValueError(f"Nie udało się zaktualizować "f"checksumu migracji {version}")

                applied_migrations[version] = (migration_file.name, checksum)

            elif stored_checksum != checksum:
                raise ValueError("Zawartosc wykonanej migracji ulegla zmianie")
            
            print(f"Migracja {version} zostala juz wykonana")
            continue

        print(f"Nowa migracja do wykonania: {version}")
        with conn:
            with conn.cursor() as cur:
                cur.execute(sql)
                cur.execute(
                            """
                            INSERT INTO public.schema_migrations (version, filename, checksum) VALUES (%s, %s, %s);
                            """,
                            (version, migration_file.name,checksum)
                )
        applied_migrations[version] = (migration_file.name,checksum)