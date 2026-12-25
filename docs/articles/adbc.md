# ADBC backend

The stable default transfer path uses DBI/RPostgres. The optional
*experimental* ADBC path can stream Arrow batches directly from
PostgreSQL, but it depends on local driver builds and SSL support, which
the CRAN version of `adbcpostgresql` does not provide.

``` r
library(db2pq)
```

``` r
adbc_diagnostics()
wrds_update_pq("dsi", "crsp", transfer_method = "adbc")
```

If the ADBC path reports an SSL/libpq error, use
`transfer_method = "dbi"` or use an ADBC PostgreSQL driver that is built
against an SSL-capable `libpq`. WRDS requires SSL, and the stable WRDS
path remains DBI/RPostgres.

## Skip type discovery on large PostgreSQL servers

By default the PostgreSQL ADBC driver reads the type catalog when it
opens a database. This can take considerable time on WRDS. For queries
that use only built-in PostgreSQL types, driver 1.13 or later can use
its [built-in type
mapping](https://arrow.apache.org/adbc/current/driver/postgresql.html#resolving-composite-and-user-defined-types).
The package still looks up the selected table’s columns and decimal
precision.

If your installed `adbcpostgresql` package uses an older driver, select
a compatible shared library with the driver manager. Substitute its full
path for the example path below.

``` r
Sys.setenv(
  DB2PQ_ADBC_POSTGRES_DRIVER_BACKEND = "drivermanager",
  ADBC_POSTGRESQL_DRIVER = "/path/to/libadbc_driver_postgresql.so"
)
```

Set the resolver before opening the connection. This example writes to a
temporary directory.

``` r
Sys.setenv(DB2PQ_ADBC_POSTGRES_TYPE_RESOLVER_MODE = "builtin")
wrds_update_pq("dsi", "crsp", data_dir = tempdir(), transfer_method = "adbc")
Sys.unsetenv("DB2PQ_ADBC_POSTGRES_TYPE_RESOLVER_MODE")
```

Leave the setting unset for composite or user-defined types. The driver
needs catalog information to interpret them. The setting has no effect
on the default RPostgres path.
