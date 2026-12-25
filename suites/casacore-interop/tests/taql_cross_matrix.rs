// SPDX-License-Identifier: LGPL-3.0-or-later
//! TaQL queries checked with both table writers and both query engines.

#![cfg(feature = "cpp-interop-tests")]

use TaqlFixtureKind::{Array, Simple, VarShape};
use casa_test_support::taql_interop::{TaqlCheck, TaqlFixtureKind, assert_taql_cross_matrix};

/// Identical SELECT dialects differ only in how they bind the input table.
#[track_caller]
fn compare(fixture: TaqlFixtureKind, query: &str, tolerance: f64) {
    let (columns, tail) = query.split_once(" FROM $1").expect("C++ table binding");
    assert_taql_cross_matrix(
        fixture,
        &format!("{columns}{tail}"),
        query,
        TaqlCheck::Compare(tolerance),
    );
}

#[test]
fn cross_select_star() {
    compare(Simple, "SELECT * FROM $1", 0.0);
}

#[test]
fn cross_select_where_gt() {
    compare(Simple, "SELECT * FROM $1 WHERE id > 45", 0.0);
}

#[test]
fn cross_select_where_compound() {
    compare(
        Simple,
        "SELECT * FROM $1 WHERE flux > 20.0 AND category = 'star'",
        1e-6,
    );
}

#[test]
fn cross_select_where_like() {
    compare(Simple, "SELECT * FROM $1 WHERE name LIKE 'SRC_00%'", 0.0);
}

#[test]
fn cross_select_where_between() {
    compare(Simple, "SELECT * FROM $1 WHERE id BETWEEN 10 AND 14", 0.0);
}

#[test]
fn cross_select_where_in() {
    compare(Simple, "SELECT * FROM $1 WHERE id IN (1, 3, 5, 7)", 0.0);
}

#[test]
fn cross_select_where_not_in() {
    compare(Simple, "SELECT * FROM $1 WHERE id NOT IN (0, 1)", 0.0);
}

#[test]
fn cross_select_where_expression() {
    compare(Simple, "SELECT * FROM $1 WHERE flux * 2.0 > 48.0", 1e-6);
}

#[test]
fn cross_select_order_by() {
    compare(Simple, "SELECT * FROM $1 ORDER BY flux DESC", 1e-6);
}

#[test]
fn cross_select_limit_offset() {
    compare(Simple, "SELECT * FROM $1 LIMIT 5 OFFSET 10", 0.0);
}

#[test]
fn cross_select_distinct() {
    // Rust gives the first occurrence, casacore sorts the distinct values.
    assert_taql_cross_matrix(
        Simple,
        "SELECT DISTINCT category",
        "SELECT DISTINCT category FROM $1",
        TaqlCheck::Unordered,
    );
}

#[test]
fn cross_select_projection() {
    compare(Simple, "SELECT id, name FROM $1 WHERE flux > 24.0", 0.0);
}

#[test]
fn compare_select_where_flux() {
    compare(Simple, "SELECT id, flux FROM $1 WHERE flux > 20.0", 1e-6);
}

#[test]
fn compare_select_between() {
    compare(Simple, "SELECT id FROM $1 WHERE id BETWEEN 10 AND 14", 0.0);
}

#[test]
fn compare_select_order_by_desc_limit() {
    compare(
        Simple,
        "SELECT id, flux FROM $1 ORDER BY flux DESC LIMIT 10",
        1e-6,
    );
}

#[test]
fn compare_select_like() {
    compare(Simple, "SELECT name FROM $1 WHERE name LIKE 'SRC_00%'", 0.0);
}

#[test]
fn compare_full_pipeline() {
    compare(
        Simple,
        "SELECT id, name, flux FROM $1 WHERE category = 'star' ORDER BY flux DESC LIMIT 3",
        1e-6,
    );
}

#[test]
fn cross_string_length_function() {
    assert_taql_cross_matrix(
        Simple,
        "SELECT * WHERE length(name) > 6",
        "SELECT * FROM $1 WHERE strlength(name) > 6",
        TaqlCheck::Compare(0.0),
    );
}

#[test]
fn cross_regex_match() {
    assert_taql_cross_matrix(
        Simple,
        "SELECT * WHERE name =~ p/^SRC_00.*/",
        "SELECT * FROM $1 WHERE name ~ m/^SRC_00.*/",
        TaqlCheck::Compare(0.0),
    );
}

#[test]
fn cross_regex_negated() {
    assert_taql_cross_matrix(
        Simple,
        "SELECT * WHERE name !~ p/^SRC_00.*/",
        "SELECT * FROM $1 WHERE name !~ m/^SRC_00.*/",
        TaqlCheck::Compare(0.0),
    );
}

#[test]
fn cross_bitwise_and_filter() {
    compare(Simple, "SELECT * FROM $1 WHERE (id & 1) = 0", 0.0);
}

#[test]
fn cross_bitwise_or_filter() {
    compare(Simple, "SELECT * FROM $1 WHERE (id | 16) > 16", 0.0);
}

#[test]
fn cross_bitwise_xor_filter() {
    compare(Simple, "SELECT * FROM $1 WHERE (id ^ 3) > 10", 0.0);
}

#[test]
fn cross_in_range() {
    compare(Simple, "SELECT * FROM $1 WHERE id IN [10:20]", 0.0);
}

#[test]
fn cross_iif_filter() {
    compare(
        Simple,
        "SELECT * FROM $1 WHERE iif(flux > 20.0, TRUE, FALSE)",
        1e-6,
    );
}

#[test]
fn cross_array_element_select() {
    compare(Array, "SELECT idata[1,2] FROM $1", 1e-6);
}

#[test]
fn cross_array_slice_select() {
    compare(Array, "SELECT idata[1:2,] FROM $1", 1e-6);
}

#[test]
fn cross_array_element_filter() {
    compare(Array, "SELECT * FROM $1 WHERE idata[1,1] > 10", 1e-6);
}

#[test]
fn cross_style_python_filter() {
    compare(
        Array,
        "USING STYLE PYTHON SELECT * FROM $1 WHERE idata[0,0] > 10",
        1e-6,
    );
}

#[test]
fn cross_array_full_slice() {
    compare(Array, "SELECT fdata[1:3,1:2] FROM $1", 1e-6);
}

#[test]
fn cross_runningmean() {
    compare(Array, "SELECT runningmean(fdata, 2) FROM $1", 1e-6);
}

#[test]
fn cross_runningsum() {
    compare(Array, "SELECT runningsum(fdata, 1) FROM $1", 1e-6);
}

#[test]
fn cross_boxedmean() {
    compare(Array, "SELECT boxedmean(fdata, 3) FROM $1", 1e-6);
}

#[test]
fn cross_sums_axis1() {
    compare(Array, "SELECT sums(fdata, 1) FROM $1", 1e-6);
}

#[test]
fn cross_means_axis2() {
    compare(Array, "SELECT means(fdata, 2) FROM $1", 1e-6);
}

#[test]
fn cross_mins_axis1() {
    compare(Array, "SELECT mins(idata, 1) FROM $1", 1e-6);
}

#[test]
fn cross_maxs_axis2() {
    compare(Array, "SELECT maxs(idata, 2) FROM $1", 1e-6);
}

#[test]
fn cross_groupby_gcount() {
    compare(
        Simple,
        "SELECT category, gcount() FROM $1 GROUP BY category",
        0.0,
    );
}

#[test]
fn cross_groupby_gsum() {
    compare(
        Simple,
        "SELECT category, gsum(flux) FROM $1 GROUP BY category",
        1e-6,
    );
}

#[test]
fn cross_groupby_gmin_gmax() {
    compare(
        Simple,
        "SELECT category, gmin(flux), gmax(flux) FROM $1 GROUP BY category",
        1e-6,
    );
}

#[test]
fn cross_groupby_gmean() {
    compare(
        Simple,
        "SELECT category, gmean(flux) FROM $1 GROUP BY category",
        1e-6,
    );
}

#[test]
fn cross_gaggr() {
    compare(
        Simple,
        "SELECT category, gaggr(id) FROM $1 GROUP BY category",
        1e-6,
    );
}

#[test]
fn cross_growid() {
    compare(
        Simple,
        "SELECT category, growid() FROM $1 GROUP BY category",
        1e-6,
    );
}

#[test]
fn cross_upper_lower_filter() {
    compare(
        Simple,
        "SELECT * FROM $1 WHERE upper(category) = 'STAR'",
        0.0,
    );
}

#[test]
fn cross_substr_filter() {
    compare(
        Simple,
        "SELECT * FROM $1 WHERE substr(name, 0, 3) = 'SRC'",
        0.0,
    );
}

#[test]
fn cross_trim_filter() {
    compare(
        Simple,
        "SELECT * FROM $1 WHERE trim(category) = 'star'",
        0.0,
    );
}

#[test]
fn cross_abs_filter() {
    compare(Simple, "SELECT * FROM $1 WHERE abs(dec) > 30.0", 1e-6);
}

#[test]
fn cross_column_alias() {
    compare(
        Simple,
        "SELECT id, flux AS brightness FROM $1 WHERE flux > 20.0",
        1e-6,
    );
}

#[test]
fn cross_count_select() {
    assert_taql_cross_matrix(
        Simple,
        "COUNT SELECT * WHERE flux > 20.0",
        "COUNT * FROM $1 WHERE flux > 20.0",
        TaqlCheck::Execute,
    );
}

#[test]
fn cross_having_count() {
    compare(
        Simple,
        "SELECT category, gcount() FROM $1 GROUP BY category HAVING gcount() > 5",
        0.0,
    );
}

#[test]
fn cross_having_sum() {
    compare(
        Simple,
        "SELECT category, gsum(flux) FROM $1 GROUP BY category HAVING gsum(flux) > 50.0",
        1e-6,
    );
}

#[test]
fn cross_ddl_create_and_open_in_both_directions() {
    compare(Simple, "SELECT id, name FROM $1 WHERE id < 5", 0.0);
}

#[test]
fn cross_trig_functions() {
    compare(
        Simple,
        "SELECT * FROM $1 WHERE sin(ra) > 0.5 AND cos(dec) < 0.0",
        1e-6,
    );
}

#[test]
fn cross_complex_pipeline_2() {
    compare(
        Simple,
        "SELECT id, name FROM $1 WHERE flux > 10.0 AND category != 'nebula' ORDER BY id ASC LIMIT 20 OFFSET 5",
        0.0,
    );
}

#[test]
fn cross_sqrt_filter() {
    compare(Simple, "SELECT * FROM $1 WHERE sqrt(flux) > 4.0", 1e-6);
}

#[test]
fn cross_log_filter() {
    compare(Simple, "SELECT * FROM $1 WHERE log(flux + 1.0) > 2.0", 1e-6);
}

#[test]
fn cross_floor_ceil_filter() {
    compare(
        Simple,
        "SELECT * FROM $1 WHERE floor(flux) != ceil(flux)",
        1e-6,
    );
}

#[test]
fn cross_power_filter() {
    compare(Simple, "SELECT * FROM $1 WHERE flux ** 2.0 > 400.0", 1e-6);
}

#[test]
fn cross_modulo_filter() {
    compare(Simple, "SELECT * FROM $1 WHERE id % 3 = 0", 0.0);
}

#[test]
fn cross_is_not_null() {
    assert_taql_cross_matrix(
        Simple,
        "SELECT * WHERE flux IS NOT NULL",
        "SELECT * FROM $1 WHERE !isnull(flux)",
        TaqlCheck::Compare(0.0),
    );
}

#[test]
fn cross_not_between() {
    compare(
        Simple,
        "SELECT * FROM $1 WHERE id NOT BETWEEN 10 AND 40",
        0.0,
    );
}

#[test]
fn cross_or_condition() {
    compare(
        Simple,
        "SELECT * FROM $1 WHERE category = 'star' OR category = 'pulsar'",
        0.0,
    );
}

#[test]
fn cross_bool_filter() {
    compare(Simple, "SELECT id, flag FROM $1 WHERE flag = true", 0.0);
}

#[test]
fn cross_int64_filter() {
    compare(
        Simple,
        "SELECT id, bigid FROM $1 WHERE bigid > 20000000",
        0.0,
    );
}

#[test]
fn cross_bool_select_all() {
    compare(Simple, "SELECT id, flag, bigid FROM $1 WHERE id < 6", 0.0);
}

#[test]
fn cross_complex_select() {
    compare(Simple, "SELECT id, vis FROM $1 WHERE id < 5", 1e-6);
}

#[test]
fn cross_varshape_select_all() {
    compare(VarShape, "SELECT vardata, label FROM $1", 1e-6);
}

#[test]
fn cross_varshape_filter() {
    compare(VarShape, "SELECT vardata FROM $1 WHERE label = 'R5'", 1e-6);
}

#[test]
fn cross_varshape_nelements() {
    compare(VarShape, "SELECT nelements(vardata), label FROM $1", 0.0);
}
