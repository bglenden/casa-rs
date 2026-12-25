// SPDX-License-Identifier: LGPL-3.0-or-later
#include "casacore_cpp_common.h"

#include <casacore/tables/DataMan/StandardStMan.h>
#include <casacore/tables/DataMan/StManAipsIO.h>
#include <cmath>
#include <type_traits>

using casacore_shim::guarded;
using casacore::Complex;
using casacore::Float;
using casacore::IPosition;
using casacore::Table;

namespace {

casacore_shim::TerminateGuard terminate_guard;

// The two middle rows repeat a transposed shape. All four cells have the
// same size, so a reader that only remembers the cell size loses the axes.
template <class T, class Manager>
void write_cells(const char* path) {
    casacore::TableDesc desc("", casacore::TableDesc::Scratch);
    desc.addColumn(casacore::ArrayColumnDesc<T>("data", 2));
    casacore::SetupNewTable setup(path, desc, Table::New);
    Manager manager;
    setup.bindAll(manager);
    Table table(setup, 4);
    casacore::ArrayColumn<T> data(table, "data");
    constexpr int width = std::is_same_v<T, Float> ? 3 : 4;
    const IPosition normal(2, 2, width), transposed(2, width, 2);
    casacore::uInt row = 0;
    float next = 1;
    for (const auto& shape : {normal, transposed, transposed, normal}) {
        data.setShape(row, shape);
        casacore::Array<T> cell(shape);
        for (auto& value : cell) {
            if constexpr (std::is_same_v<T, Float>) {
                value = next;
            } else {
                value = Complex(next, next / 2);
            }
            ++next;
        }
        data.put(row++, cell);
    }
    table.flush();
}

bool matches(Float actual, float expected) { return actual == expected; }

bool matches(Complex actual, float expected) {
    return std::abs(actual.real() - expected) <= 1e-5f &&
           std::abs(actual.imag() - expected / 2) <= 1e-5f;
}

template <class T>
void verify_cells(const char* path) {
    Table table(path, Table::Old);
    if (table.nrow() != 4)
        throw std::runtime_error("expected 4 rows, got " + std::to_string(table.nrow()));
    casacore::ArrayColumn<T> data(table, "data");
    constexpr int size = std::is_same_v<T, Float> ? 6 : 8;
    for (int row = 0; row < 4; ++row) {
        const int n0 = row == 0 || row == 3 ? 2 : size / 2;
        const int n1 = size / n0;
        const auto cell = data(row);
        const auto label = "row " + std::to_string(row);
        if (!cell.shape().isEqual(IPosition(2, n0, n1)))
            throw std::runtime_error(label + " shape mismatch");
        // Check coordinates, independently of the writer's storage iterator.
        for (int j = 0; j < n1; ++j) {
            for (int i = 0; i < n0; ++i) {
                const float expected = 1 + row * size + j * n0 + i;
                if (!matches(cell(IPosition(2, i, j)), expected))
                    throw std::runtime_error(label + " [" + std::to_string(i) + "," +
                                             std::to_string(j) + "] mismatch");
            }
        }
    }
}

} // namespace

extern "C" {

int32_t cpp_table_write_aipsio_variable_array(const char* path, char** out_error) {
    return guarded(out_error, [&] { write_cells<Float, casacore::StManAipsIO>(path); },
                   "unknown exception in write_aipsio_variable_array");
}

int32_t cpp_table_verify_aipsio_variable_array(const char* path, char** out_error) {
    return guarded(out_error, [&] { verify_cells<Float>(path); },
                   "unknown exception in verify_aipsio_variable_array");
}

int32_t cpp_table_write_ssm_variable_array(const char* path, char** out_error) {
    return guarded(out_error, [&] { write_cells<Float, casacore::StandardStMan>(path); });
}

int32_t cpp_table_verify_ssm_variable_array(const char* path, char** out_error) {
    return guarded(out_error, [&] { verify_cells<Float>(path); });
}

int32_t cpp_table_write_aipsio_complex_variable_array(const char* path, char** out_error) {
    return guarded(out_error, [&] { write_cells<Complex, casacore::StManAipsIO>(path); });
}

int32_t cpp_table_verify_aipsio_complex_variable_array(const char* path, char** out_error) {
    return guarded(out_error, [&] { verify_cells<Complex>(path); });
}

int32_t cpp_table_write_ssm_complex_variable_array(const char* path, char** out_error) {
    return guarded(out_error, [&] { write_cells<Complex, casacore::StandardStMan>(path); });
}

int32_t cpp_table_verify_ssm_complex_variable_array(const char* path, char** out_error) {
    return guarded(out_error, [&] { verify_cells<Complex>(path); });
}

} // extern "C"
