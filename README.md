# vdb-postgres-engine

The Go half of VDB for Postgres. It reads the Source, answers `vdb.so` in VDB's PostgreSQL, and passes `vdb-core`'s storage requests on to that PostgreSQL. `vdb-core` decides the merge; PostgreSQL stores the changed rows and holds the locks.

| File | Holds |
|---|---|
| `engine.go` | Settings and the driver `vdb-core` runs |
| `front.go`, `encoding.go` | The client's connection: each statement goes through `vdb.query.received` before PostgreSQL parses it |
| `tables.go` | Tables, views and routines in `vdb-core`'s catalog: the schema copy and a client's DDL |
| `expiry.go` | Closing Source snapshots that are idle or too old |
| `limits.go` | The size of what VDB stores, and the memory it uses, for `vdb-core`'s limits |
| `session.go` | One PostgreSQL session: its requests, and what they ask of `vdb-core` |
| `batch.go` | Statements that change many rows: which rows may go in a batch, and what `vdb-core` and the Source are asked about a batch |
| `claim.go` | The rules for the first change of a Source row, for locks on Source rows, and for unique checks against the Source |
| `source.go` | Reads on the Source in pages, table descriptions, row identities |
| `storage.go` | `vdb-core`'s storage interface, carried out in the client's PostgreSQL session |
| `outcome.go` | Waiting for PostgreSQL to report that a write stands or a commit is done, so that `vdb-core` raises an event only then |
| `steps.go` | The steps the engine asks of that session, and the count and time of each kind |
| `wire.go` | The messages between Go and `vdb.so` |
| `memory.go` | Gives the memory of a large statement back once the engine is idle |

## Using it

```go
cfg := engine.DefaultConfig()            // then set Socket, Server, SourceDSN, ClientTLS, Login
app := core.New(cfg.CoreConfig())
driver, err := engine.NewDriver(cfg, app.DriverAPI())
app.UseDriver(driver)
go app.Run()                             // serves vdb.so
driver.ServeClients("0.0.0.0:5432")      // once the environment is complete
```

The product, [`vdb-postgres`](https://github.com/virtual-db/vdb-postgres), runs PostgreSQL, copies the Source's schema and accounts, checks logins and reads the settings. One engine serves one `core.App` per process.

## Build

```sh
make lint build test
```

It depends on `vdb-core` and `pgx`. The `vdb-core` pin is a commit of `main` that raises record and transaction events only for what happened; it moves to the next tag when there is one. What the engine does against a real PostgreSQL is tested in `vdb-postgres/tests`.

## Plugins

`VDB_PLUGIN_DIR` names the folder with the plugins. `vdb-core` runs them, as for MySQL. `vdb.so` asks Go only for what a plugin has a handler for.

- **Events** come when the thing has happened. A write or commit waits inside its pipeline until PostgreSQL reports the outcome. If PostgreSQL undoes it, there is no event.
- **Logins** reach the plugin when PostgreSQL has let the client into the database. If the plugin refuses, the client gets an error and no session.
- **A statement's text** reaches it before PostgreSQL parses it, so also a text PostgreSQL cannot read. A client that sends statements ahead of their results has them seen before the earlier ones end.
- **DDL** reaches the catalog when PostgreSQL has confirmed the commit: `vdb.schema.invalidated` for tables, and recorded objects for views, functions, procedures and triggers.
- **Limits and snapshots** raise `vdb.limit.reached` and `vdb.snapshot.expired`.
- **`vdb.query.completed`** has the text that ran. Its `ErrorCode` is a 16-bit number, so a SQLSTATE with letters becomes 65535.
- **Rows** go one by one, not in batches, when a handler may change or refuse them.

`tests/plugins/` in `vdb-postgres` compares all this with VDB for MySQL.

## A DELETE of every row

It takes one step, as in VDB for MySQL: `vdb-core`'s `DeleteAll` runs the `vdb.write.truncate` pipeline, and the table gets one mark that hides all its Source rows. A rollback, also to a savepoint, takes the mark away.

- Plugins get one `vdb.table.truncated` event with the number of rows. Rows another session inserts meanwhile stay, as in PostgreSQL. So a reader of the change set must take `Truncate` as "the Source's rows are gone", not as "the table is empty".
- The mark also hides rows that are added to the Source later, as after a `TRUNCATE`.
- A plugin gets one call of `vdb.write.truncate`, and then one of `vdb.write.delete` for each row that VDB stores.
- The rows go one by one when more than 20,000 rows are changed already. `vdb.so` has more such cases, listed in its README.

## License

Elastic License 2.0 (ELv2). See [LICENSE.md](LICENSE.md).
