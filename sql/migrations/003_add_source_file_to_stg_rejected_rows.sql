ALTER TABLE staging.stg_rejected_rows
ADD COLUMN IF NOT EXISTS source_file TEXT;