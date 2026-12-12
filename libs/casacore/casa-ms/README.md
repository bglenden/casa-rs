# casa-ms

Read, write, and select visibility data in casacore MeasurementSets.

## Main types

- `MeasurementSet` — Typed MeasurementSet storage, subtables, and visibility access.
- `MeasurementSetBuilder` — Construction of MeasurementSet schemas and tables.
- `MsSelection` — A reusable selection over MAIN rows, channels, and products.

Select two field IDs for a later visibility operation.

```rust
use casa_ms::MsSelection;

let _selection = MsSelection::new().field(&[0, 2]);
```

## MeasurementSet selection grammar

Use `MeasurementSet::resolve_casa_selection` for CASA text selectors.
`RowGrammar::Transform` and `RowGrammar::FlagData` apply task-specific
defaults, particularly for incomplete times. The standard numeric helpers
also serve callers without an open MeasurementSet.

| Selector | CASA forms and examples |
| --- | --- |
| Scan and observation | Comma-separated nonnegative IDs, ascending inclusive ranges (`1,3~5`), comparisons and paired bounds (`>1&<5`). IDs must fit a signed 32-bit integer. Equal endpoints, descending ranges and negative IDs are errors. |
| Array | Numeric IDs, ranges and comparisons over ARRAY_ID. |
| Field | IDs, ranges, names and patterns resolved against FIELD. |
| Intent | State IDs, ranges and OBS_MODE patterns such as `*TARGET*`. |
| Spectral window | Window IDs, names, patterns or frequency selections with optional channel lists. In `2~4:0~10^2;15`, each window selects channels 0 through 10 in steps of two and channel 15. See the [window grammar](src/selection/spw_expr/mod.rs). |
| Antenna | Semicolon-separated baseline terms, optional leading `!`, antenna lists, station names, regular expressions and lengths. The [baseline grammar](src/selection/antenna_expr/mod.rs) details cross- and autocorrelation operators. |
| Feed | Feed IDs and ranges, pairs with ampersand operators and semicolon-separated terms with optional negation. |
| Time | Instants, comparisons, intervals and durations. See the [time grammar](src/selection/time_expr/mod.rs) for omitted components and integration widths. |
| UV distance | Comma-separated distances, comparisons or ranges in meters, kilometers or wavelengths, including `klambda` and `Mlambda`. |

Different criteria intersect. For example, an explicit data description
must also match the selected window and correlation. An empty intersection
selects no rows. Channel restrictions apply within the surviving windows.

The [standalone numeric parsers](src/selection/syntax.rs) have a narrower
scope. `parse_numeric_id_selector` normalizes descending ranges and accepts
equal endpoints. `parse_spw_selector` accepts numeric window and channel
clauses. Repeating a window combines its channel clauses in expression order,
and a whole-window clause removes channel restrictions for that window.
Use the table-aware resolver for names or frequencies.
