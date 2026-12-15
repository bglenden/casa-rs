# B3 one-worker memory replay

Truth class: current descriptive
Last reality check: 2026-12-13
Verification: just docs-check

[Issue 738](https://github.com/bglenden/casa-rs/issues/738) originally
reported a refusal on entry to the first minor cycle. This replay checks
the fixes in [PR 745](https://github.com/bglenden/casa-rs/pull/745)
on the original VLASS B3 input. The input archive SHA-256 was
`b80d5e87487ab8ab01faa064c4cd48db6d93446fd0add208c051dd574e0d353a`.

Use the B3 CPU recipe with one worker, 4096² at 0.6 arcsec, fields
1107–1127, 1512–1532 and 1542–1562, phase centre 1525, SPWs 2,7,12,17,
baselines below 12 km, 32 W planes, pointing enabled, two Taylor terms,
scales 0,5,12, a user mask, 2,000 iterations and nsigma 5. Enable
`CASA_RS_IMAGER_RUN_SUMMARY=1` and stage timing. For the cold run only,
limit detected available memory to 12,400,000,000 bytes before policy
selection in a temporary build. Restore the source and rebuild for
the warm-cache comparison. No admission or allocator override ships.

## Results

| Measurement | Cold, capped | Warm, stock |
| --- | ---: | ---: |
| Available bytes | 12,400,000,000 | 17,015,996,416 |
| Peak reserved bytes | 9,809,199,902 | 9,809,199,902 |
| Process peak RSS bytes | 7,109,050,368 | 7,112,540,160 |
| Completed phases | 35 | 35 |
| Major cycles | 11 | 11 |
| Minor iterations | 141 | 141 |

Both stopped on nsigma with code 8. Each phase's live owner charges sum
to its closing reservation. Every peak reservation fits its capacity.
CASA independently read all 19 output image tables from both runs.
Shapes, pixels (including NaN locations), masks, units, restoring beams,
reference pixels, reference values and increments matched exactly.
A separate attempt while compiling detected only 6,865,207,296 bytes
available and correctly refused the first minor cycle.

## Where the memory goes

The table pairs summary charges with macOS `vmmap -summary` observations
from the stock process. Sample after each phase event. The process keeps
running, so a snapshot may include the start of the following phase.
Footprint and RSS are process measures. Neither identifies an allocation's
owner. Peaks in different stages need not coincide.

| Phase | Peak reserved MB | Closing MB | Stock peak RSS MB so far | Sampled physical footprint |
| --- | ---: | ---: | ---: | ---: |
| Preparation | 2,180 | 2,180 | 187 | 98 MiB |
| Setup | 4,430 | 3,850 | 410 | 2.8 GiB |
| Major 1 | 7,381 | 6,174 | 4,587 | 3.8 GiB |
| Minor preparation 1 | 7,348 | 6,207 | 4,587 | 3.5 GiB |
| Minor 1 | 9,792 | 6,619 | 7,090 | 4.2 GiB |
| Minor preparation 11 | 7,777 | 6,636 | 7,113 | 2.7 GiB |
| Products | 6,636 | 2,449 | 7,113 | Process exited |

| Owner | Largest charge MB | What it covers and why the bound is retained |
| --- | ---: | --- |
| Grids | 2,147 | Grid accumulators during transforms. A single owner finishes its grid in place. The reservation covers all cells even when pages remain untouched. |
| Taylor planes | 3,087 | Resident image families and the normal state during replacement. One 4096² real binary64 plane is 134,217,728 bytes. The peak is about 23 planes. Minor cycles borrow the resident planes. |
| Scratch | 3,639 | Maximum simultaneous solver or transform work, including FFT planning. Spectra can be released after forming the Hessian. Sampling after a cycle misses that peak. |
| Visibilities | 2,145 | The source plan is 1,968,951,988 bytes for 325 rows per block, including 11,534,336 bytes of I/O staging and 1,956,029,776 for POINTING alone. Passes add batch buffers. |
| CF cells | 1,536 | The cache log reports 1,401,547,392 bytes for all groups. The rest covers catalog storage, slots, shared cell handles and read workspace. |
| Workers | 0 | One CPU worker uses the pass buffers above. No separate parallel distribution allocation. |
| Products | 2,250 | Setup checks product demand in advance. The actual products phase peaks at 1,980 MB for this owner. Building and publishing are sequential. |
| Other | 309 | Shared caches, metadata and setup support. The process reserves its table and FFT plan caches before filling them. |

The largest persistent difference comes from reserving the POINTING
query before the selected series exists. The MSv2 reader bounds all
candidate rows at four polynomial terms, one scan block, catalog
construction and the returned series. Antennas and time spans can change
across partitions. Cached answers can be evicted and the query retried
with the whole budget. Shrinking the bound to the last answer's size
would lose the guarantee that the next permitted query fits.
See `pointing_bound` in `casa-ms` and `PointingCache` in `casa-imaging`.

The complementary counting allocator runs in the isolated
`admission_memory` test binary. All four cases selected by
`cargo test --release -p casa-imaging --test admission_memory mtmfs -- --test-threads=1`
passed. The two close-admission tests check the 1.2 × peak plus fixed
allowance bound as well as undercharging. The allocator measurements in
[7bd63c152](https://github.com/bglenden/casa-rs/commit/7bd63c152) and
[a8df96dcd](https://github.com/bglenden/casa-rs/commit/a8df96dcd)
give the corresponding 2048² controls in MB (reserved / held). The first
pass used 988 / 942, minor preparation 214 / 197, minor cycle 700 / 693
and products 1,128 / 1,082. These smaller controls measure transients
that phase-boundary snapshots miss. The B3 owner column reports planned
bounds, with no claim of independently tagged heap peaks.
