// SPDX-License-Identifier: LGPL-3.0-or-later
// Tile-order fixtures: hypercolumns whose data columns differ in pixel size.
//
// casacore lays a tile out over a hypercolumn's data columns by descending
// tile pixel size (Bool last), from the order of the hypercolumn definition
// or, without one, of the table description (TiledStMan::setup). Its sort
// is not stable: GenSortIndirect sorts ascending, ties by position, and
// reverses the result, so equal sizes come out in descending position.
//
// Shape mixed: TiledShapeStMan, hypercolumn "TiledMixed" defined with data
// columns [flag, sigma, data, weight]. Description order flag, data, weight,
// sigma (all 2-D, variable shape). Tile order: data, weight, sigma, flag;
// the two Float columns take descending definition position, not the
// description's order.
//   rows 0-1: [2,3] cells; rows 2-3: [3,2] cells (two hypercubes).
//   At column-major index i of row r:
//     data   = (10r + i, -i)       weight = 0.5(r + 1) + i
//     sigma  = 100 + 10r + i       flag   = (i + r) odd
//   The patched form negates data and inverts flag in rows 1 and 3, as
//   casa-rs's in-place patch does.
//
// Column no definition: TiledColumnStMan "TiledCol" with no hypercolumn
// definition. Description order count (Int), flag (Bool), value (Double),
// amp (Float), all fixed [2,3]. Tile order: value, amp, count, flag; Int and
// Float take descending description position.
//   3 rows. At index i of row r:
//     count = 1000r + i            flag  = i % 3 == r
//     value = 0.25 + r + 10i       amp   = -1.5(i + 1) - r
//
// Each table is written little-endian, or big-endian by the _big_endian
// writer.
#include "casacore_cpp_common.h"
#include <casacore/casa/Arrays/Vector.h>
#include <casacore/tables/DataMan/TiledCellStMan.h>
#include <casacore/tables/DataMan/TiledColumnStMan.h>
#include <casacore/tables/DataMan/TiledDataStMan.h>
#include <casacore/tables/DataMan/TiledDataStManAccessor.h>
#include <casacore/tables/DataMan/TiledShapeStMan.h>
#include <casacore/tables/DataMan/TiledStManAccessor.h>

#include <functional>

using casacore_shim::run_fixture;

namespace {

using casacore::Bool;
using casacore::Complex;
using casacore::Double;
using casacore::Float;
using casacore::Int;
using casacore::IPosition;
using casacore::uInt;

constexpr uInt kMixedRows = 4;
constexpr uInt kNoDefRows = 3;

IPosition mixed_shape(uInt row) { return row < 2 ? IPosition(2, 2, 3) : IPosition(2, 3, 2); }

bool mixed_patched(uInt row, bool patched) { return patched && (row == 1 || row == 3); }

Complex mixed_data(uInt row, uInt i, bool patched) {
    Complex value(10.0f * row + i, -1.0f * i);
    return mixed_patched(row, patched) ? -value : value;
}
Float mixed_weight(uInt row, uInt i) { return 0.5f * (row + 1) + i; }
Float mixed_sigma(uInt row, uInt i) { return 100.0f + 10.0f * row + i; }
Bool mixed_flag(uInt row, uInt i, bool patched) {
    bool flag = (i + row) % 2 == 1;
    return mixed_patched(row, patched) ? !flag : flag;
}

Int nodef_count(uInt row, uInt i) { return Int(1000 * row + i); }
Bool nodef_flag(uInt row, uInt i) { return i % 3 == row; }
Double nodef_value(uInt row, uInt i) { return 0.25 + row + 10.0 * i; }
Float nodef_amp(uInt row, uInt i) { return -1.5f * (i + 1) - row; }

template <typename T>
casacore::Array<T> make_cell(const IPosition& shape, const std::function<T(uInt)>& value) {
    casacore::Array<T> cell(shape);
    T* data = cell.data();
    for (uInt i = 0; i < cell.nelements(); i++) {
        data[i] = value(i);
    }
    return cell;
}

template <typename T>
void check_cell(const casacore::Table& table, const char* column, uInt row,
                const IPosition& shape, const std::function<T(uInt)>& expected) {
    casacore::ArrayColumn<T> col(table, column);
    casacore::Array<T> cell = col(row);
    const std::string at = std::string(column) + " row " + std::to_string(row);
    if (!cell.shape().isEqual(shape)) {
        throw std::runtime_error(at + ": shape mismatch");
    }
    casacore::Bool deleteIt;
    const T* values = cell.getStorage(deleteIt);
    for (uInt i = 0; i < cell.nelements(); i++) {
        if (!(values[i] == expected(i))) {
            cell.freeStorage(values, deleteIt);
            throw std::runtime_error(at + " [" + std::to_string(i) + "] differs");
        }
    }
    cell.freeStorage(values, deleteIt);
}

// The shape-mixed table under a TiledShapeStMan, or under a TiledCellStMan,
// whose every cell is its own hypercube of [2,2] tiles crossing the cell's
// edges.
enum class MixedManager { Shape, Cell };

void write_mixed_impl(const std::string& path, casacore::Table::EndianFormat endian,
                      MixedManager manager) {
    casacore::TableDesc td("", casacore::TableDesc::Scratch);
    td.addColumn(casacore::ArrayColumnDesc<Bool>("flag", 2));
    td.addColumn(casacore::ArrayColumnDesc<Complex>("data", 2));
    td.addColumn(casacore::ArrayColumnDesc<Float>("weight", 2));
    td.addColumn(casacore::ArrayColumnDesc<Float>("sigma", 2));
    casacore::Vector<casacore::String> data(4);
    data(0) = "flag";
    data(1) = "sigma";
    data(2) = "data";
    data(3) = "weight";
    const bool shape_manager = manager == MixedManager::Shape;
    td.defineHypercolumn("TiledMixed", shape_manager ? 3 : 2, data);

    casacore::SetupNewTable setup(path, td, casacore::Table::New);
    if (shape_manager) {
        setup.bindAll(casacore::TiledShapeStMan("TiledMixed", IPosition(3, 2, 3, 2)));
    } else {
        setup.bindAll(casacore::TiledCellStMan("TiledMixed", IPosition(2, 2, 2)));
    }
    casacore::Table table(setup, casacore::Table::Plain, kMixedRows, casacore::False, endian);

    casacore::ArrayColumn<Bool> flag(table, "flag");
    casacore::ArrayColumn<Complex> cdata(table, "data");
    casacore::ArrayColumn<Float> weight(table, "weight");
    casacore::ArrayColumn<Float> sigma(table, "sigma");
    for (uInt row = 0; row < kMixedRows; row++) {
        const IPosition shape = mixed_shape(row);
        cdata.put(row, make_cell<Complex>(shape, [row](uInt i) { return mixed_data(row, i, false); }));
        weight.put(row, make_cell<Float>(shape, [row](uInt i) { return mixed_weight(row, i); }));
        sigma.put(row, make_cell<Float>(shape, [row](uInt i) { return mixed_sigma(row, i); }));
        flag.put(row, make_cell<Bool>(shape, [row](uInt i) { return mixed_flag(row, i, false); }));
    }
    table.flush();
}

void verify_shape_mixed_impl(const std::string& path, bool patched) {
    casacore::Table table(path, casacore::Table::Old);
    if (table.nrow() != kMixedRows) {
        throw std::runtime_error("expected 4 rows, found " + std::to_string(table.nrow()));
    }
    for (uInt row = 0; row < kMixedRows; row++) {
        const IPosition shape = mixed_shape(row);
        check_cell<Complex>(table, "data", row, shape,
                            [row, patched](uInt i) { return mixed_data(row, i, patched); });
        check_cell<Float>(table, "weight", row, shape, [row](uInt i) { return mixed_weight(row, i); });
        check_cell<Float>(table, "sigma", row, shape, [row](uInt i) { return mixed_sigma(row, i); });
        check_cell<Bool>(table, "flag", row, shape,
                         [row, patched](uInt i) { return mixed_flag(row, i, patched); });
    }
}

// Put the no-definition fixture's cells of `row`.
void put_column_nodef_row(casacore::Table& table, uInt row) {
    const IPosition shape(2, 2, 3);
    casacore::ArrayColumn<Int>(table, "count")
        .put(row, make_cell<Int>(shape, [row](uInt i) { return nodef_count(row, i); }));
    casacore::ArrayColumn<Bool>(table, "flag")
        .put(row, make_cell<Bool>(shape, [row](uInt i) { return nodef_flag(row, i); }));
    casacore::ArrayColumn<Double>(table, "value")
        .put(row, make_cell<Double>(shape, [row](uInt i) { return nodef_value(row, i); }));
    casacore::ArrayColumn<Float>(table, "amp")
        .put(row, make_cell<Float>(shape, [row](uInt i) { return nodef_amp(row, i); }));
}

void write_column_nodef_impl(const std::string& path, casacore::Table::EndianFormat endian,
                             uInt rows) {
    const IPosition shape(2, 2, 3);
    const int option = casacore::ColumnDesc::Direct | casacore::ColumnDesc::FixedShape;
    casacore::TableDesc td("", casacore::TableDesc::Scratch);
    td.addColumn(casacore::ArrayColumnDesc<Int>("count", shape, option));
    td.addColumn(casacore::ArrayColumnDesc<Bool>("flag", shape, option));
    td.addColumn(casacore::ArrayColumnDesc<Double>("value", shape, option));
    td.addColumn(casacore::ArrayColumnDesc<Float>("amp", shape, option));

    casacore::SetupNewTable setup(path, td, casacore::Table::New);
    casacore::TiledColumnStMan tsm("TiledCol", IPosition(3, 2, 3, 2));
    setup.bindAll(tsm);
    casacore::Table table(setup, casacore::Table::Plain, rows, casacore::False, endian);
    for (uInt row = 0; row < rows; row++) {
        put_column_nodef_row(table, row);
    }
    table.flush();
}

void verify_column_nodef_impl(const std::string& path) {
    casacore::Table table(path, casacore::Table::Old);
    if (table.nrow() != kNoDefRows) {
        throw std::runtime_error("expected 3 rows, found " + std::to_string(table.nrow()));
    }
    const IPosition shape(2, 2, 3);
    for (uInt row = 0; row < kNoDefRows; row++) {
        check_cell<Int>(table, "count", row, shape, [row](uInt i) { return nodef_count(row, i); });
        check_cell<Bool>(table, "flag", row, shape, [row](uInt i) { return nodef_flag(row, i); });
        check_cell<Double>(table, "value", row, shape, [row](uInt i) { return nodef_value(row, i); });
        check_cell<Float>(table, "amp", row, shape, [row](uInt i) { return nodef_amp(row, i); });
    }
}

// The no-definition table with no rows opens with every column's fixed
// shape and casacore's one hypercube, of that shape and an empty row axis,
// which its first row extends (#764 review).
void verify_column_nodef_empty_impl(const std::string& path) {
    const IPosition shape(2, 2, 3);
    {
        casacore::Table table(path, casacore::Table::Old);
        if (table.nrow() != 0) {
            throw std::runtime_error("expected no rows, found " + std::to_string(table.nrow()));
        }
        for (const char* column : {"count", "flag", "value", "amp"}) {
            if (!casacore::TableColumn(table, column).shapeColumn().isEqual(shape)) {
                throw std::runtime_error(std::string(column) + ": not a fixed [2,3] column");
            }
        }
        casacore::ROTiledStManAccessor tiles(table, "count", casacore::True);
        if (tiles.nhypercubes() != 1 ||
            !tiles.getHypercubeShape(0).isEqual(IPosition(3, 2, 3, 0)) ||
            !tiles.getTileShape(0).isEqual(IPosition(3, 2, 3, 2))) {
            throw std::runtime_error("expected one [2,3,0] hypercube of [2,3,2] tiles");
        }
    }
    {
        casacore::Table table(path, casacore::Table::Update);
        table.addRow(1);
        put_column_nodef_row(table, 0);
        table.flush();
    }
    casacore::Table table(path, casacore::Table::Old);
    if (table.nrow() != 1) {
        throw std::runtime_error("expected the first row, found " + std::to_string(table.nrow()));
    }
    check_cell<Int>(table, "count", 0, shape, [](uInt i) { return nodef_count(0, i); });
    check_cell<Bool>(table, "flag", 0, shape, [](uInt i) { return nodef_flag(0, i); });
    check_cell<Double>(table, "value", 0, shape, [](uInt i) { return nodef_value(0, i); });
    check_cell<Float>(table, "amp", 0, shape, [](uInt i) { return nodef_amp(0, i); });
}

void verify_mixed_definition_impl(const std::string& path, MixedManager manager) {
    verify_shape_mixed_impl(path, false);
    casacore::Table table(path, casacore::Table::Old);
    const casacore::TableDesc& td = table.tableDesc();
    if (!td.isHypercolumn("TiledMixed")) {
        throw std::runtime_error("missing hypercolumn definition TiledMixed");
    }
    casacore::Vector<casacore::String> hc_data, hc_coord, hc_id;
    const uInt hc_ndim = td.hypercolumnDesc("TiledMixed", hc_data, hc_coord, hc_id);
    const uInt expected_ndim = manager == MixedManager::Shape ? 3u : 2u;
    if (hc_ndim != expected_ndim) {
        throw std::runtime_error("TiledMixed ndim=" + std::to_string(hc_ndim) + ", expected " +
                                 std::to_string(expected_ndim));
    }
    const char* expected_data[4] = {"flag", "sigma", "data", "weight"};
    if (hc_data.nelements() != 4) {
        throw std::runtime_error("TiledMixed data columns count mismatch");
    }
    for (uInt i = 0; i < 4; i++) {
        if (static_cast<const std::string&>(hc_data(i)) != expected_data[i]) {
            throw std::runtime_error("TiledMixed data[" + std::to_string(i) + "]=" +
                                     std::string(hc_data(i)));
        }
    }
    for (const casacore::String& name : hc_coord) {
        if (!name.empty()) {
            throw std::runtime_error("unexpected TiledMixed coord column: " + std::string(name));
        }
    }
    for (const casacore::String& name : hc_id) {
        if (!name.empty()) {
            throw std::runtime_error("unexpected TiledMixed id column: " + std::string(name));
        }
    }
    casacore::Record info = table.dataManagerInfo();
    if (info.nfields() != 1) {
        throw std::runtime_error("expected 1 data manager, found " + std::to_string(info.nfields()));
    }
    const casacore::Record& dm = info.subRecord(0);
    const std::string dm_name = dm.asString("NAME");
    const std::string dm_type = dm.asString("TYPE");
    const std::string expected_type =
        manager == MixedManager::Shape ? "TiledShapeStMan" : "TiledCellStMan";
    if (dm_name != "TiledMixed" || dm_type != expected_type) {
        throw std::runtime_error("expected DM TiledMixed/" + expected_type + ", found " +
                                 dm_name + "/" + dm_type);
    }
}

casacore::Vector<casacore::String> make_coord_names(bool with_time) {
    casacore::Vector<casacore::String> coords(with_time ? 3 : 2);
    coords(0) = "pol";
    coords(1) = "freq";
    if (with_time) {
        coords(2) = "time";
    }
    return coords;
}

casacore::Vector<Int> make_pol_vec(uInt base, uInt len) {
    casacore::Vector<Int> v(len);
    for (uInt i = 0; i < len; i++) {
        v(i) = static_cast<Int>(base + i);
    }
    return v;
}

casacore::Vector<Double> make_freq_vec(Double base, uInt len) {
    casacore::Vector<Double> v(len);
    for (uInt i = 0; i < len; i++) {
        v(i) = base + 0.5 + static_cast<Double>(i);
    }
    return v;
}

enum class CoordManager { Column, Shape, Cell, Data };

uInt coord_rows(CoordManager mgr) { return mgr == CoordManager::Cell ? 3u : 4u; }

IPosition coord_data_shape(CoordManager mgr, uInt row) {
    switch (mgr) {
        case CoordManager::Column:
            return IPosition(2, 2, 3);
        case CoordManager::Shape:
        case CoordManager::Data:
            return row < 2 ? IPosition(2, 2, 3) : IPosition(2, 3, 2);
        case CoordManager::Cell:
            if (row == 0) return IPosition(2, 2, 3);
            if (row == 1) return IPosition(2, 3, 2);
            return IPosition(2, 2, 4);
    }
    return IPosition(2, 2, 3);
}

uInt coord_pol_base(CoordManager mgr, uInt row) {
    if (mgr == CoordManager::Column) return 10u;
    if (mgr == CoordManager::Cell) return (row + 1u) * 10u;
    return row < 2 ? 10u : 20u;
}

Double coord_freq_base(CoordManager mgr, uInt row) {
    if (mgr == CoordManager::Column) return 100.0;
    if (mgr == CoordManager::Cell) return static_cast<Double>((row + 1u) * 100u);
    return row < 2 ? 100.0 : 200.0;
}

void write_coord_impl(const std::string& path, casacore::Table::EndianFormat endian,
                      CoordManager mgr) {
    casacore::TableDesc td("", casacore::TableDesc::Scratch);
    if (mgr == CoordManager::Column) {
        const IPosition dshape(2, 2, 3);
        const IPosition pshape(1, 2);
        const IPosition fshape(1, 3);
        td.addColumn(casacore::ArrayColumnDesc<Float>("data", dshape, casacore::ColumnDesc::FixedShape));
        td.addColumn(casacore::ArrayColumnDesc<Int>("pol", pshape, casacore::ColumnDesc::FixedShape));
        td.addColumn(casacore::ArrayColumnDesc<Double>("freq", fshape, casacore::ColumnDesc::FixedShape));
    } else {
        td.addColumn(casacore::ArrayColumnDesc<Float>("data", 2));
        td.addColumn(casacore::ArrayColumnDesc<Int>("pol", 1));
        td.addColumn(casacore::ArrayColumnDesc<Double>("freq", 1));
    }
    if (mgr != CoordManager::Cell) {
        td.addColumn(casacore::ScalarColumnDesc<Double>("time"));
    }
    if (mgr == CoordManager::Data) {
        td.addColumn(casacore::ScalarColumnDesc<Int>("id"));
    }

    const uInt hc_ndim = mgr == CoordManager::Cell ? 2u : 3u;
    casacore::Vector<casacore::String> id_cols =
        mgr == CoordManager::Data ? casacore::Vector<casacore::String>(1, "id")
                                  : casacore::Vector<casacore::String>();
    td.defineHypercolumn("TiledCoord", hc_ndim, casacore::Vector<casacore::String>(1, "data"),
                         make_coord_names(mgr != CoordManager::Cell), id_cols);

    casacore::SetupNewTable setup(path, td, casacore::Table::New);
    if (mgr == CoordManager::Column) {
        setup.bindAll(casacore::TiledColumnStMan("TiledCoord", IPosition(3, 2, 3, 2)));
    } else if (mgr == CoordManager::Shape) {
        setup.bindAll(casacore::TiledShapeStMan("TiledCoord", IPosition(3, 2, 3, 2)));
    } else if (mgr == CoordManager::Cell) {
        setup.bindAll(casacore::TiledCellStMan("TiledCoord", IPosition(2, 2, 2)));
    } else {
        setup.bindAll(casacore::TiledDataStMan("TiledCoord"));
    }

    const uInt nrows = coord_rows(mgr);
    casacore::Table table(setup, casacore::Table::Plain, nrows, casacore::False, endian);
    if (mgr == CoordManager::Data) {
        casacore::TiledDataStManAccessor accessor(table, "TiledCoord");
        casacore::Record first;
        first.define("id", Int(10));
        first.define("pol", make_pol_vec(10, 2));
        first.define("freq", make_freq_vec(100.0, 3));
        casacore::Vector<Double> t0(2);
        t0(0) = 5000.0;
        t0(1) = 5001.5;
        first.define("time", t0);
        accessor.addHypercube(IPosition(3, 2, 3, 2), IPosition(3, 2, 3, 1), first);

        casacore::Record second;
        second.define("id", Int(20));
        second.define("pol", make_pol_vec(20, 3));
        second.define("freq", make_freq_vec(200.0, 2));
        casacore::Vector<Double> t1(2);
        t1(0) = 5003.0;
        t1(1) = 5004.5;
        second.define("time", t1);
        accessor.addHypercube(IPosition(3, 3, 2, 2), IPosition(3, 3, 2, 2), second);
    }

    casacore::ArrayColumn<Float> data(table, "data");
    for (uInt row = 0; row < nrows; row++) {
        const IPosition dshape = coord_data_shape(mgr, row);
        data.put(row, make_cell<Float>(dshape, [row](uInt i) { return 100.0f * row + i; }));
        if (mgr != CoordManager::Data) {
            casacore::ArrayColumn<Int>(table, "pol")
                .put(row, make_pol_vec(coord_pol_base(mgr, row), static_cast<uInt>(dshape(0))));
            casacore::ArrayColumn<Double>(table, "freq")
                .put(row, make_freq_vec(coord_freq_base(mgr, row), static_cast<uInt>(dshape(1))));
            if (mgr != CoordManager::Cell) {
                casacore::ScalarColumn<Double>(table, "time").put(row, 5000.0 + 1.5 * row);
            }
        }
    }
    table.flush();
}

void verify_coord_impl(const std::string& path, CoordManager mgr) {
    casacore::Table table(path, casacore::Table::Old);
    const uInt nrows = coord_rows(mgr);
    if (table.nrow() != nrows) {
        throw std::runtime_error("coord nrow mismatch");
    }
    for (uInt row = 0; row < nrows; row++) {
        const IPosition dshape = coord_data_shape(mgr, row);
        check_cell<Float>(table, "data", row, dshape, [row](uInt i) { return 100.0f * row + i; });
        const uInt pol_base = coord_pol_base(mgr, row);
        check_cell<Int>(table, "pol", row, IPosition(1, dshape(0)),
                       [pol_base](uInt i) { return static_cast<Int>(pol_base + i); });
        const Double freq_base = coord_freq_base(mgr, row);
        check_cell<Double>(table, "freq", row, IPosition(1, dshape(1)),
                           [freq_base](uInt i) { return freq_base + 0.5 + static_cast<Double>(i); });
        if (mgr != CoordManager::Cell) {
            const Double got = casacore::ScalarColumn<Double>(table, "time")(row);
            const Double expected = 5000.0 + 1.5 * row;
            if (got != expected) {
                throw std::runtime_error("time row mismatch");
            }
        }
        if (mgr == CoordManager::Data) {
            const Int got = casacore::ScalarColumn<Int>(table, "id")(row);
            const Int expected = row < 2 ? 10 : 20;
            if (got != expected) {
                throw std::runtime_error("id row mismatch");
            }
        }
    }
}

}  // namespace

extern "C" {

int32_t cpp_table_write_tiled_shape_mixed(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        write_mixed_impl(p, casacore::Table::LittleEndian, MixedManager::Shape);
    },
                       "unknown exception in write_tiled_shape_mixed");
}

int32_t cpp_table_write_tiled_shape_mixed_big_endian(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        write_mixed_impl(p, casacore::Table::BigEndian, MixedManager::Shape);
    },
                       "unknown exception in write_tiled_shape_mixed_big_endian");
}

int32_t cpp_table_write_tiled_cell_mixed(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        write_mixed_impl(p, casacore::Table::LittleEndian, MixedManager::Cell);
    },
                       "unknown exception in write_tiled_cell_mixed");
}

int32_t cpp_table_write_tiled_cell_mixed_big_endian(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        write_mixed_impl(p, casacore::Table::BigEndian, MixedManager::Cell);
    },
                       "unknown exception in write_tiled_cell_mixed_big_endian");
}

int32_t cpp_table_verify_tiled_shape_mixed(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) { verify_shape_mixed_impl(p, false); },
                       "unknown exception in verify_tiled_shape_mixed");
}

int32_t cpp_table_verify_tiled_shape_mixed_patched(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) { verify_shape_mixed_impl(p, true); },
                       "unknown exception in verify_tiled_shape_mixed_patched");
}

int32_t cpp_table_verify_tiled_shape_mixed_definition(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        verify_mixed_definition_impl(p, MixedManager::Shape);
    },
                       "unknown exception in verify_tiled_shape_mixed_definition");
}

int32_t cpp_table_verify_tiled_cell_mixed_definition(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        verify_mixed_definition_impl(p, MixedManager::Cell);
    },
                       "unknown exception in verify_tiled_cell_mixed_definition");
}

int32_t cpp_table_write_tiled_column_coord(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        write_coord_impl(p, casacore::Table::LittleEndian, CoordManager::Column);
    },
                       "unknown exception in write_tiled_column_coord");
}

int32_t cpp_table_write_tiled_column_coord_big_endian(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        write_coord_impl(p, casacore::Table::BigEndian, CoordManager::Column);
    },
                       "unknown exception in write_tiled_column_coord_big_endian");
}

int32_t cpp_table_verify_tiled_column_coord(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        verify_coord_impl(p, CoordManager::Column);
    },
                       "unknown exception in verify_tiled_column_coord");
}

int32_t cpp_table_write_tiled_shape_coord(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        write_coord_impl(p, casacore::Table::LittleEndian, CoordManager::Shape);
    },
                       "unknown exception in write_tiled_shape_coord");
}

int32_t cpp_table_write_tiled_shape_coord_big_endian(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        write_coord_impl(p, casacore::Table::BigEndian, CoordManager::Shape);
    },
                       "unknown exception in write_tiled_shape_coord_big_endian");
}

int32_t cpp_table_verify_tiled_shape_coord(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        verify_coord_impl(p, CoordManager::Shape);
    },
                       "unknown exception in verify_tiled_shape_coord");
}

int32_t cpp_table_write_tiled_cell_coord(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        write_coord_impl(p, casacore::Table::LittleEndian, CoordManager::Cell);
    },
                       "unknown exception in write_tiled_cell_coord");
}

int32_t cpp_table_write_tiled_cell_coord_big_endian(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        write_coord_impl(p, casacore::Table::BigEndian, CoordManager::Cell);
    },
                       "unknown exception in write_tiled_cell_coord_big_endian");
}

int32_t cpp_table_verify_tiled_cell_coord(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        verify_coord_impl(p, CoordManager::Cell);
    },
                       "unknown exception in verify_tiled_cell_coord");
}

int32_t cpp_table_write_tiled_data_coord(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        write_coord_impl(p, casacore::Table::LittleEndian, CoordManager::Data);
    },
                       "unknown exception in write_tiled_data_coord");
}

int32_t cpp_table_write_tiled_data_coord_big_endian(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        write_coord_impl(p, casacore::Table::BigEndian, CoordManager::Data);
    },
                       "unknown exception in write_tiled_data_coord_big_endian");
}

int32_t cpp_table_verify_tiled_data_coord(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        verify_coord_impl(p, CoordManager::Data);
    },
                       "unknown exception in verify_tiled_data_coord");
}

int32_t cpp_table_write_tiled_column_nodef(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        write_column_nodef_impl(p, casacore::Table::LittleEndian, kNoDefRows);
    },
                       "unknown exception in write_tiled_column_nodef");
}

int32_t cpp_table_write_tiled_column_nodef_big_endian(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        write_column_nodef_impl(p, casacore::Table::BigEndian, kNoDefRows);
    },
                       "unknown exception in write_tiled_column_nodef_big_endian");
}

int32_t cpp_table_verify_tiled_column_nodef(const char* path, char** out_error) {
    return run_fixture(path, out_error, verify_column_nodef_impl,
                       "unknown exception in verify_tiled_column_nodef");
}

int32_t cpp_table_write_tiled_column_nodef_empty(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
        write_column_nodef_impl(p, casacore::Table::LittleEndian, 0);
    },
                       "unknown exception in write_tiled_column_nodef_empty");
}

int32_t cpp_table_write_tiled_column_nodef_empty_big_endian(const char* path, char** out_error) {
    return run_fixture(path, out_error, [](const std::string& p) {
                       write_column_nodef_impl(p, casacore::Table::BigEndian, 0);
                   },
                       "unknown exception in write_tiled_column_nodef_empty_big_endian");
}

int32_t cpp_table_verify_tiled_column_nodef_empty(const char* path, char** out_error) {
    return run_fixture(path, out_error, verify_column_nodef_empty_impl,
                       "unknown exception in verify_tiled_column_nodef_empty");
}

}  // extern "C"
