ALTER SYSTEM SET max_connections TO '200';
SELECT pg_reload_conf();

CREATE TABLE Transactions (
time TIMESTAMP NOT NULL,
id UUID NOT NULL,
amount DECIMAL NOT NULL,
db TEXT NOT NULL
);

SELECT create_hypertable('Transactions', by_range('time'));
ALTER TABLE Transactions SET (
timescaledb.enable_columnstore,
timescaledb.orderby = 'time ASC',
timescaledb.segmentby = 'id'
);
