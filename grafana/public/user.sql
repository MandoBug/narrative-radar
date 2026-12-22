-- The public dashboard's login. It can see counts, but never a post or an account.
\getenv password GRAFANA_PUBLIC_DB_PASSWORD
CREATE USER grafana_public PASSWORD :'password' CONNECTION LIMIT 10;
ALTER USER grafana_public SET statement_timeout = '5s';
GRANT SELECT ON activity TO grafana_public;
