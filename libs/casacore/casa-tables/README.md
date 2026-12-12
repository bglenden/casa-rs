# casa-tables

Read and write casacore tables and evaluate TaQL queries.

## Main types

- `Table` — Row and column access, metadata, and table persistence.
- `TableSchema` — Typed columns, shapes, and table descriptors.
- `TableOptions` — Filesystem path and opening or storage configuration.
- `QueryResult` — Rows or values produced by a table query.

Create an empty in-memory table.

```rust
use casa_tables::Table;

let table = Table::new();
assert_eq!(table.row_count(), 0);
```

## Standalone records and log filtering

Parse once with `taql::RecordExpression::parse("flux > 1.0 && valid")`, then
call `matches(&record)` for each `casa_core::RecordValue`. Use `evaluate`
for arbitrary values such as `flux * 2`. Predicates require a scalar Boolean.
Field names and types are checked during evaluation. The default index style
is one-based Glish. Use `USING STYLE PYTHON` for zero-based indexing.
There is no table context for joins, aggregates or table-specific functions.

Use `log_table::LogFilterTaql::parse("PRIORITY == 'WARN'")` and call
`matches(&message)` before sending a `CasaLogRecord` to a sink. The same
TaQL evaluator sees the stored fields TIME (MJD seconds), PRIORITY, MESSAGE,
LOCATION and OBJECT_ID.

## ASCII import

`ascii::read_ascii(path, &options)` builds a table from casacore text.
Set `AsciiInput::separator` to a space for whitespace fields or a comma for
simple CSV. Supply column names and types as two header lines, for example

```text
flux,label
D,A
1.5,"a,b"
```

A separate header, explicit names and types, or first-row inference are
also available. Use a single ASCII separator and one physical line per row.
Quoted separators are supported. Multiline CSV fields and bracketed CASA
text dump arrays are unsupported. Use flat arrays with types such as
`D2,3`. Numeric conversion can substitute defaults for malformed values.

## Inspecting table locks

On Unix, run `cargo run -p casars-cli --bin showtablelock -- path/to/table`.
This queries POSIX lock bytes without acquiring a lock or creating a lock
file. It shows one visible holder's PID, read/write or open-only state,
and permanent mark. With multiple readers the kernel may return any one
of them. A snapshot cannot detect handles with locking disabled or
guarantee future availability. The verbose casacore sync-data dump is
outside this command's scope.
