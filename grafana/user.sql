-- Grafana gets its own login that can read mentions but never change them.
\getenv password GRAFANA_DB_PASSWORD
CREATE USER grafana PASSWORD :'password';
GRANT SELECT ON mentions TO grafana;
