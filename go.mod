module github.com/virtual-db/vdb-postgres-engine

go 1.27.4

require (
	github.com/jackc/pgx/v5 v5.13.0
	github.com/virtual-db/vdb-core v0.1.0-alpha.6.0.20261224054524-8de253b3535a
	golang.org/x/text v0.41.0
)

require (
	github.com/AnqorDX/pipeline v0.0.1-alpha-1 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/kr/text v0.2.0 // indirect
	github.com/rogpeppe/go-internal v1.16.0 // indirect
	github.com/tidwall/btree v1.8.2 // indirect
	github.com/virtual-db/vdb-core/types v0.0.0 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

replace github.com/virtual-db/vdb-core => ../vdb-core

replace github.com/virtual-db/vdb-core/types => ../vdb-core/types
