# Component-only simobserve graphics timing

Truth class: current descriptive
Last reality check: 2026-12-05
Verification: pinned `testComp_intAll` input and paired CASA/native Python timings

The comparison uses the pinned CASA 6.7.6.14 `testComp_intAll` case and its
archived `core5ps.clist`. Optimized native Python `e83622248` and CASA
6.7.6.14 ran on an Apple M2 Mac mini. The former release comparison
reported median calls of 0.524 s for native and 0.504 s for CASA.
[Pinned CASA test](../../resources/casa-compat/upstream-binding-tests/6.7.6.14/test_task_simobserve.py#L873) ·
[Original timing and issue](https://github.com/bglenden/casa-rs/issues/2390)

The call models a 28 s integration sequence with `integration='4s'`,
`antennalist='alma.out01.cfg'`, `mapsize=['20arcsec','20arcsec']`,
`direction='J2000 19h00m00 -23d00m00'`, `compwidth='10MHz'`, `comp_nchan=1`,
`maptype='ALMA'`, `setpointings=True`, `obsmode='int'`, `thermalnoise=''`,
`t_ground=269`, `refdate='2014/05/21'` and `graphics='file'`. Native receives
the 35 s TAI minus UTC offset as `hourangle` to align the observation epoch
with CASA, using the offset returned by CASA Measures on that date.

Each round starts one warmup per engine and then measures six runs per
engine in `ABBABAABABBA` order. Both engines use the same Matplotlib
backend and one OpenBLAS, OpenMP and Accelerate worker. Task wall time
starts after importing the provider and includes creation and rendering
of the figures. Whole-process wall time includes Python startup and the
provider import.

| Round | Engine | Task median (s) | Task range (s) | Provider import median (s) | Process median (s) |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | CASA | 0.609 | 0.585–0.748 | 5.438 | 6.225 |
| 1 | Native | 0.581 | 0.554–0.693 | 0.044 | 0.703 |
| 2 | CASA | 0.598 | 0.579–0.602 | 5.361 | 6.122 |
| 2 | Native | 0.557 | 0.551–0.571 | 0.044 | 0.678 |

Individual measured task wall times in seconds, in run order for each engine.

| Round | Engine | Samples (s) |
| --- | --- | --- |
| 1 | CASA | 0.614581, 0.623790, 0.603410, 0.748449, 0.585070, 0.585521 |
| 1 | Native | 0.605029, 0.603435, 0.692770, 0.553946, 0.557822, 0.556323 |
| 2 | CASA | 0.579237, 0.600690, 0.598880, 0.602323, 0.597226, 0.585573 |
| 2 | Native | 0.556368, 0.554518, 0.563463, 0.551375, 0.557319, 0.571299 |

Both engines generated the observation and sky-model PNGs at 640 × 480
and wrote 8,575 MeasurementSet rows. The final pair in each round matched
all 17,150 visibility flags exactly. CASA C++ readback gave normalized RMS
differences of `6.28e-8` for `DATA`, `2.53e-11` for UVW and `1.71e-9`
for the component sky image. The PNG checks covered file names, format and
dimensions. Native task medians were 28 ms and 41 ms below CASA in the two
rounds, respectively. The earlier 20 ms native delay did not recur.
