
CREATE SCHEMA IF NOT EXISTS ref AUTHORIZATION dwh;

CREATE TABLE IF NOT EXISTS ref.bank_country_prefixes (
    prefix TEXT PRIMARY KEY,
    country_name TEXT NOT NULL
);

INSERT INTO ref.bank_country_prefixes (prefix, country_name)
VALUES
    ('GERMANY', 'Germany'),
    ('SWITZERLAND', 'Switzerland'),
    ('CHINA', 'China'),
    ('FRANCE', 'France'),
    ('INDIA', 'India'),
    ('ISRAEL', 'Israel'),
    ('UK', 'United Kingdom'),
    ('ITALY', 'Italy'),
    ('JAPAN', 'Japan'),
    ('SPAIN', 'Spain'),
    ('AUSTRALIA', 'Australia'),
    ('CANADA', 'Canada'),
    ('RUSSIA', 'Russia'),
    ('MEXICO', 'Mexico'),
    ('SAUDI ARABIA', 'Saudi Arabia'),
    ('NETHERLANDS', 'Netherlands'),
    ('BRAZIL', 'Brazil'),
    ('BELGIUM', 'Belgium'),
    ('AUSTRIA', 'Austria'),
    ('GREECE', 'Greece'),
    ('PORTUGAL', 'Portugal'),
    ('IRELAND', 'Ireland'),
    ('FINLAND', 'Finland'),
    ('SLOVAKIA', 'Slovakia'),
    ('CROATIA', 'Croatia'),
    ('LITHUANIA', 'Lithuania'),
    ('SLOVENIA', 'Slovenia'),
    ('ESTONIA', 'Estonia'),
    ('LATVIA', 'Latvia'),
    ('CYPRUS', 'Cyprus'),
    ('MALTA', 'Malta'),
    ('LUXEMBOURG', 'Luxembourg')
ON CONFLICT (prefix) DO NOTHING;
