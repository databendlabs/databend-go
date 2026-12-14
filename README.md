# databend-go

Golang driver for [databend cloud](https://www.databend.com/)

## Installation

```
go get github.com/datafuselabs/databend-go
```

## Key features

- Supports native Databend HTTP client-server protocol
- Compatibility with [`database/sql`](#std-databasesql-interface)

# Examples

## Connecting

Connection can be achieved either via a DSN string with the
format `https://user:password@host/database?<query_option>=<value>` and sql/Open method such
as `https://username:password@tenant--warehousename.ch.datafusecloud.com/test`.

```go
import (
"database/sql"
_ "github.com/datafuselabs/databend-go"
)

func ConnectDSN() error {
dsn, cfg, err := getDSN()
if err != nil {
log.Fatalf("failed to create DSN from Config: %v, err: %v", cfg, err)
}
conn, err := sql.Open("databend", dsn)
if err != nil {
return err
}
return conn.Ping()
}
```

## Connection Settings

If you are using the [databend cloud](https://app.databend.com/) you can get the connection settings using the following
way.

- host - the connect host such as `tenant--warehousename.ch.datafusecloud.com` that you can get from databend cloud as
  follows:
  <img width="1084" alt="image" src="https://user-images.githubusercontent.com/7600925/201461064-d503cfb3-43e0-4c7c-b270-2898452ebc8e.png">

- username/password - auth credentials that you can get from databend cloud connect page as above
- private_key_file - use key-pair authentication instead of a password, see [key-pair authentication](docs/connection.md#key-pair-authentication)
- database - select the current default database

## Query Result Transport

The driver uses JSON query results by default.

To opt in to the HTTP Arrow transport while keeping the public `database/sql` interface unchanged,
set `query_result_format=arrow` in the DSN or set `cfg.QueryResultFormat = godatabend.QueryResultFormatArrow`.

When Arrow is enabled, the driver only uses it if the server version is `>= 1.2.899`.
If the backend still returns JSON for a query, the driver transparently falls back to the existing row path.

Timestamp strings without a timezone may use either a space or `T` between
the date and time; the driver interprets them in the session timezone.

## Execution

Once a connection has been obtained, users can issue sql statements for execution via the Exec method.

```go
    dsn, cfg, err := getDSN()
if err != nil {
log.Fatalf("failed to create DSN from Config: %v, err: %v", cfg, err)
}
conn, err := sql.Open("databend", dsn)
if err != nil {
fmt.Println(err)
}
conn.Exec(`DROP TABLE IF EXISTS data`)
_, err = conn.Exec(`
    CREATE TABLE IF NOT EXISTS  data(
        Col1 TINYINT,
        Col2 VARCHAR
    )`)
if err != nil {
fmt.Println(err)
}
_, err = conn.Exec("INSERT INTO data VALUES (1, 'test-1')")
```

## Batch Insert

If the create table SQL is `CREATE TABLE test (
i64 Int64,
u64 UInt64,
f64 Float64,
s   String,
s2  String,
a16 Array(Int16),
a8  Array(UInt8),
d   Date,
t   DateTime)`
you can use the next code to batch insert data:

```go
package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"

	databend "github.com/datafuselabs/databend-go"
)

func main() {
	ctx := context.Background()
	db, err := sql.Open("databend", "http://databend:databend@localhost:8000/default?sslmode=disable")
	if err != nil {
		fmt.Println(err)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		fmt.Println(err)
	}
	defer conn.Close()

	rows := make([][]driver.Value, 0, 10)
	for i := 0; i < 10; i++ {
		rows = append(rows, []driver.Value{
			"1234",
			"2345",
			"3.1415",
			"test",
			"test2",
			"[4, 5, 6]",
			"[1, 2, 3]",
			"2021-01-01",
			"2021-01-01 00:00:00",
		})
	}
	stmt, err := databend.PrepareBatch("INSERT INTO test VALUES")
	if err != nil {
		fmt.Println(err)
	}
	if _, err := stmt.ExecBatch(ctx, conn, rows); err != nil {
		fmt.Println(err)
	}
}
```

`ExecBatch` writes the rows to a file, uploads it to a stage and inserts it with a single query.
`REPLACE INTO ... ON (...) VALUES` is supported as well.

A statement prepared with `Prepare`/`tx.Prepare` (e.g. `INSERT INTO test VALUES (?, ?)`) sends one query
per `Exec` call, so it is not suitable for inserting many rows.

## Querying Row/s

Querying a single row can be achieved using the QueryRow method. This returns a *sql.Row, on which Scan can be invoked
with pointers to variables into which the columns should be marshaled.

```go
package main

import (
	"database/sql"
	"fmt"

	_ "github.com/datafuselabs/databend-go"
)

func main() {
	// create table data (col1 uint8, col2 string);
	// insert into data values(1,'col2');
	conn, err := sql.Open("databend", "http://databend:databend@localhost:8000/default?sslmode=disable")
	if err != nil {
		fmt.Println(err)
	}
	row := conn.QueryRow("SELECT * FROM data")
	var (
		col1 uint8
		col2 string
	)
	if err := row.Scan(&col1, &col2); err != nil {
		fmt.Println(err)
	}
	fmt.Println(col2)
}
```

Iterating multiple rows requires the Query method. This returns a *sql.Rows struct on which Next can be invoked to
iterate through the rows. QueryContext equivalent allows passing of a context.

```go
package main

import (
	"database/sql"
	"fmt"

	_ "github.com/datafuselabs/databend-go"
)

func main() {
	// create table data (col1 uint8, col2 string);
	// insert into data values(1,'col2');
	conn, err := sql.Open("databend", "http://databend:databend@localhost:8000/default?sslmode=disable")
	if err != nil {
		fmt.Println(err)
	}
	row, err := conn.Query("SELECT * FROM data")
	var (
		col1 uint8
		col2 string
	)
	for row.Next() {
		if err := row.Scan(&col1, &col2); err != nil {
			fmt.Println(err)
		}
		fmt.Println(col2)
	}
}
```

## Type Mapping

The following table outlines the mapping between Databend types and Go types:

| Databend Type      | Go Type   |
|--------------------|-----------|
| TINYINT            | int8      |
| SMALLINT           | int16     |
| INT                | int32     |
| BIGINT             | int64     |
| TINYINT UNSIGNED   | uint8     |
| SMALLINT UNSIGNED  | uint16    |
| INT UNSIGNED       | uint32    |
| BIGINT UNSIGNED    | uint64    |
| Float32            | float32   |
| Float64            | float64   |
| Bitmap             | string    |
| Binary             | []byte    |
| Decimal            | decimal.Decimal|
| String             | string    |
| Geometry           | string / []byte |
| Geography          | string / []byte |
| Date               | time.Time |
| DateTime           | time.Time |
| Array(T)           | string    |
| Tuple(T1, T2, ...) | string    |
| Variant            | string    |

`Binary` is returned as raw `[]byte`. If you scan it into `string`, `database/sql` applies its default `[]byte` to `string` conversion; this does not reformat the value using `binary_output_format`.

`Geometry` and `Geography` follow the current `geometry_output_format` setting. `WKB` and `EWKB` return `[]byte`; `WKT`, `EWKT`, and `GEOJSON` return `string`.

## Compatibility

- If databend version >= v0.9.0 or later, you need to use databend-go version >= v0.3.0.
- If databend version < 1.2.371, you need to use databend-go version < 0.5.7 and if your databend version >= 1.2.371, you need the databend-go version >=0.5.7. Because from [1.2.371](https://github.com/datafuselabs/databend/releases/tag/v1.2.371), databend support transaction and databend-go has some brake changes.
