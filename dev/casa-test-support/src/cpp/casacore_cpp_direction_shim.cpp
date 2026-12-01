// SPDX-License-Identifier: LGPL-3.0-or-later
#include "casacore_cpp_common.h"

#include <casacore/casa/Arrays/Matrix.h>
#include <casacore/casa/Arrays/Vector.h>
#include <casacore/coordinates/Coordinates/DirectionCoordinate.h>

extern "C" int cpp_direction_to_pixel(
    const char* projection_name,
    const double* parameters,
    std::size_t parameter_count,
    const double* reference,
    const double* increment,
    const double* reference_pixel,
    const double* world,
    double* pixel_out,
    char** out_error)
{
    using namespace casacore;
    try {
        Vector<Double> values(parameter_count);
        for (std::size_t index = 0; index < parameter_count; ++index) {
            values[index] = parameters[index];
        }
        const Projection projection(Projection::type(projection_name), values);
        Matrix<Double> pc(2, 2, 0.0);
        pc(0, 0) = pc(1, 1) = 1.0;
        const DirectionCoordinate coordinate(
            MDirection::J2000, projection, reference[0], reference[1],
            increment[0], increment[1], pc, reference_pixel[0], reference_pixel[1]);
        Vector<Double> pixel;
        if (!coordinate.toPixel(pixel, Vector<Double>{world[0], world[1]})) {
            *out_error = casacore_shim::make_error(coordinate.errorMessage());
            return 1;
        }
        pixel_out[0] = pixel[0];
        pixel_out[1] = pixel[1];
        return 0;
    } catch (const std::exception& error) {
        *out_error = casacore_shim::make_error(error.what());
        return 1;
    } catch (...) {
        *out_error = casacore_shim::make_error("unknown casacore direction conversion failure");
        return 1;
    }
}
