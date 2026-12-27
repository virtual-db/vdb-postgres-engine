# Contributing to vdb-postgres-engine

> [!IMPORTANT]
> ### Public Contributions Are Not Yet Open
>
> VirtualDB is not currently accepting public pull requests. Please open an issue instead.

## What belongs here

The Go engine: reads of the Source, storage on PostgreSQL, pushdown, and the client's connection. Running the server, the schema copy and logins belong to the product, `vdb-postgres`. What any database could use belongs in `vdb-core`, C code in `vdb-postgres-plugins`, wiring and tests in `vdb-postgres`.

The code started as the spikes of the Postgres plan and was carried into the product; the tests that hold it to PostgreSQL's behaviour are in `vdb-postgres/tests`.
