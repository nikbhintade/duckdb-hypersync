# Writing DuckDB Sink to ingest Blockchain data with HyperSync

The README is still a work in progress, but you can get started by installing dependencies and running the scripts:

```bash
npm install
npx tsc && node --env-file=.env src/index.js
```

To explore the data, install the DuckDB CLI and open the database file with:

```bash
duckdb transfers.duckdb
```

To get the total number of transfers:

```sql
SELECT COUNT(*) AS total_rows FROM transfers;
```
