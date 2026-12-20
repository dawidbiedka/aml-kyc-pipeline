from airflow.sdk import dag, task, timezone
from datetime import datetime
from airflow.providers.postgres.hooks.postgres import PostgresHook
from contextlib import closing
import os
from airflow.sdk import Variable

@dag(
    dag_id = "load_stg_accounts",
    schedule=None,
    start_date = datetime(2025, 1, 1, tzinfo=timezone.utc),
    max_active_runs = 1,
    catchup = False
)
def load_stg_accounts():
    @task
    def transform_raw_accounts_to_stg():
        source_file = Variable.get("STG_ACCOUNTS_SOURCE_FILE")
        max_rejection_rate = float(Variable.get("MAX_REJECTION_RATE"))
        max_rejection_rows = int(Variable.get("MAX_REJECTION_ROWS"))
        hook = PostgresHook(postgres_conn_id='warehouse_db')
        conn=hook.get_conn()
        
        with closing(conn) as conn:
            with conn:
                with conn.cursor() as cur:
                    delete_old_records = """
                                    DELETE FROM staging.stg_accounts
                                    WHERE source_file = %s;
                                    """
                    cur.execute(delete_old_records, (source_file,))

                    delete_old_rejected = """
                                DELETE FROM staging.stg_rejected_rows
                                WHERE source_file = %s;
                                            """
                    cur.execute(delete_old_rejected, (source_file,))

                    insert_stg_accounts = """
                                INSERT INTO staging.stg_accounts (
                                raw_id,
                                account_number,
                                bank_id,
                                bank_name,
                                bank_country,
                                entity_id,
                                entity_name,
                                entity_type,
                                entity_number,
                                source_file,
                                source_row_number,
                                batch_id,
                                quality_issues
                            )
                            SELECT
                                r.raw_id,
                                r.account_number_raw,
                                r.bank_id_raw::BIGINT AS bank_id,
                                r.bank_name_raw,
                                b.country_name AS bank_country,
                                r.entity_id_raw,
                                r.entity_name_raw,
                                TRIM(split_part(r.entity_name_raw, '#', 1)) AS entity_type,
                                split_part(r.entity_name_raw, '#', 2)::INTEGER AS entity_number,
                                r.source_file,
                                r.source_row_number,
                                r.batch_id,
                                array_remove(
                                    ARRAY[
                                        CASE
                                            WHEN r.bank_name_raw IS NULL OR BTRIM(r.bank_name_raw) = ''
                                            THEN 'MISSING_BANK_NAME'
                                        END,
                                        CASE
                                            WHEN r.entity_id_raw IS NULL OR BTRIM(r.entity_id_raw) = ''
                                            THEN 'MISSING_ENTITY_ID'
                                        END,
                                        CASE
                                            WHEN r.entity_name_raw IS NULL OR BTRIM(r.entity_name_raw) = ''
                                            THEN 'MISSING_ENTITY_NAME'
                                        END
                                    ],
                                    NULL
                                ) AS quality_issues
                            FROM raw.raw_accounts AS r
                            LEFT JOIN ref.bank_country_prefixes AS b
                                ON r.bank_name_raw ILIKE b.prefix || '%%'
                            WHERE r.bank_id_raw ~ '^[0-9]+$'
                                AND r.bank_id_raw::NUMERIC <= 9223372036854775807
                                AND r.account_number_raw IS NOT NULL
                                AND BTRIM(r.account_number_raw) <> ''
                                AND r.source_file = %s
                                AND NOT EXISTS (
                                    SELECT 1
                                    FROM raw.raw_accounts AS dup
                                    WHERE dup.source_file = r.source_file
                                        AND dup.bank_id_raw ~ '^[0-9]+$'
                                        AND dup.bank_id_raw::NUMERIC <= 9223372036854775807
                                        AND dup.account_number_raw IS NOT NULL
                                        AND BTRIM(dup.account_number_raw) <> ''
                                        AND dup.bank_id_raw = r.bank_id_raw
                                        AND dup.account_number_raw = r.account_number_raw
                                    GROUP BY dup.bank_id_raw, dup.account_number_raw
                                    HAVING COUNT(*) > 1
                                );
                                    """
                    cur.execute(insert_stg_accounts, (source_file,))
                    
                    insert_rejected_records = """     
                                        INSERT INTO staging.stg_rejected_rows (
                                            source_table,
                                            raw_id,
                                            reason,
                                            raw_payload,
                                            batch_id,
                                            source_file
                                        )
                                        SELECT
                                            'raw.raw_accounts' AS source_table,
                                            r.raw_id,
                                            CASE
                                                WHEN r.bank_id_raw IS NULL
                                                    OR r.bank_id_raw !~ '^[0-9]+$'
                                                    THEN 'INVALID_BANK_ID'

                                                WHEN r.bank_id_raw::NUMERIC > 9223372036854775807
                                                    THEN 'BANK_ID_OUT_OF_RANGE'

                                                WHEN r.account_number_raw IS NULL
                                                    OR BTRIM(r.account_number_raw) = ''
                                                    THEN 'MISSING_ACCOUNT_NUMBER'

                                                WHEN EXISTS (
                                                    SELECT 1
                                                    FROM raw.raw_accounts AS dup
                                                    WHERE dup.source_file = r.source_file
                                                        AND dup.bank_id_raw ~ '^[0-9]+$'
                                                        AND dup.bank_id_raw::NUMERIC <= 9223372036854775807
                                                        AND dup.account_number_raw IS NOT NULL
                                                        AND BTRIM(dup.account_number_raw) <> ''
                                                        AND dup.bank_id_raw = r.bank_id_raw
                                                        AND dup.account_number_raw = r.account_number_raw
                                                    GROUP BY dup.bank_id_raw, dup.account_number_raw
                                                    HAVING COUNT(*) > 1
                                                )
                                                    THEN 'DUPLICATE_BUSINESS_KEY'
                                            END AS reason,
                                            row_to_json(r)::text AS raw_payload,
                                            r.batch_id,
                                            r.source_file
                                        FROM raw.raw_accounts AS r
                                        WHERE r.source_file = %s
                                        AND (
                                            r.bank_id_raw IS NULL
                                            OR r.bank_id_raw !~ '^[0-9]+$'
                                            OR (
                                                r.bank_id_raw ~ '^[0-9]+$'
                                                AND r.bank_id_raw::NUMERIC > 9223372036854775807
                                            )
                                            OR r.account_number_raw IS NULL
                                            OR BTRIM(r.account_number_raw) = ''
                                            OR EXISTS (
                                                SELECT 1
                                                FROM raw.raw_accounts AS dup
                                                WHERE dup.source_file = r.source_file
                                                    AND dup.bank_id_raw ~ '^[0-9]+$'
                                                    AND dup.bank_id_raw::NUMERIC <= 9223372036854775807
                                                    AND dup.account_number_raw IS NOT NULL
                                                    AND BTRIM(dup.account_number_raw) <> ''
                                                    AND dup.bank_id_raw = r.bank_id_raw
                                                    AND dup.account_number_raw = r.account_number_raw
                                                GROUP BY dup.bank_id_raw, dup.account_number_raw
                                                HAVING COUNT(*) > 1
                                            )
                                        );
                                    """
                    cur.execute(insert_rejected_records, (source_file,))
                    check_balance = """
                                SELECT
                                    (SELECT COUNT(*)
                                    FROM raw.raw_accounts
                                    WHERE source_file = %s) AS raw_count,

                                    (SELECT COUNT(*)
                                    FROM staging.stg_accounts
                                    WHERE source_file = %s) AS accepted_count,

                                    (SELECT COUNT(*)
                                    FROM staging.stg_rejected_rows
                                    WHERE source_file = %s) AS rejected_count;
                            """

                    cur.execute(
                        check_balance, (source_file, source_file, source_file)
                            )

                    raw_count, accepted_count, rejected_count = cur.fetchone()

                    if raw_count == 0:
                        raise ValueError(
                            f"Empty source: no records found for source_file={source_file}"
                        )

                    effective_limit = min(
                        raw_count * max_rejection_rate,
                        max_rejection_rows
                    )
                    if raw_count != accepted_count + rejected_count:
                        raise ValueError(
                        f"Record balance mismatch: "
                        f"raw={raw_count}, "
                        f"accepted={accepted_count}, "
                        f"rejected={rejected_count}"
                    )
                    rejection_rate = rejected_count / raw_count if raw_count else 0
                    if rejected_count > effective_limit:
                        raise ValueError(
                            f"Rejection threshold exceeded: "
                            f"rejected={rejected_count}, "
                            f"limit={effective_limit:.2f}, "
                            f"rate={rejection_rate:.4%}"
                        )

    transform_raw_accounts_to_stg()
load_stg_accounts()