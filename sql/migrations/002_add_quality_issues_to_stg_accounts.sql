ALTER TABLE staging.stg_accounts
ADD COLUMN IF NOT EXISTS quality_issues TEXT[] NOT NULL DEFAULT '{}';