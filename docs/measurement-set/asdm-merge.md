# Relational ASDM Metadata Merging in MSv2 Concatenation

Truth class: current descriptive
Last reality check: 2026-12-24
Verification: just docs-check

This document specifies how `casa-rs` merges raw `ASDM_*` MeasurementSet v2
subtables across inputs during concatenation (`casars.tasks.concat`,
`casa_mstransform::concat`, and `casa_ms::observation_io::creation::CreationPlan`),
superseding the per-input separated namespace strategy from 1.1
([#2765](https://github.com/bglenden/casa-rs/issues/2765)).

## 1. Upstream ASDM Table and Identifier Inventory

The relational merger supports all **74** upstream CASA ASDM tables derived
from CASA 6.7.x (`casatools/src/tools/sdm/Name2Table.cc`, `ASDMTables.cc`,
`casatools/src/code/alma/ASDM/TagType.cc`, `*Table.h` / `*Row.h`, and
`casatools/src/tools/table/asdmCasaSaxHandler.cc`):

- **71** verbatim `importasdm(asis=...)` tables (`ASDM_ALMARADIOMETER` through
  `ASDM_WVMCAL`).
- **3** legacy `table.fromASDM` tables (`ASDM_ALMACORRELATORMODE`,
  `ASDM_BEAM`, `ASDM_SOURCEPARAMETER`) plus legacy column-name and column-type
  variants on overlapping tables.

Any `ASDM_*` keyword outside this 74-table inventory, or any table containing
an unrecognized local-identifier-like column (`*Id` / `*ID` / `*_ID`, excluding
globally unique `*UID` `EntityRef` columns and known plain strings
`VLAWVR.wvrId`, `History.objectId`, legacy `projectId`, `obsUnitSetId`,
`dataOid`), is rejected before publication.

### 1.1 Identifier Domains (36 Total)

#### Tag-keyed Entity Tables (28 domains, 1 row per local tag)

| Table | Domain / `TagType` | Primary key column (aliases) | Cross-table / self-reference columns |
| --- | --- | --- | --- |
| `ASDM_ALMACORRELATORMODE` | `AlmaCorrelatorMode` | `AlmaCorrelatorModeId` | — (legacy) |
| `ASDM_ALMARADIOMETER` | `AlmaRadiometer` | `almaRadiometerId`, legacy `modeId` | `spectralWindowId` (`Array<Tag>?`) |
| `ASDM_ANNOTATION` | `Annotation` | `annotationId` | `antennaId` (`Array<Tag>?`) |
| `ASDM_ANTENNA` | `Antenna` | `antennaId` | `stationId` (`Tag`), `assocAntennaId` (`Tag?`, self) |
| `ASDM_BEAM` | `Beam` | `beamId` | — (legacy, opaque zero-payload) |
| `ASDM_CALDATA` | `CalData` | `calDataId` | `assocCalDataId` (`Tag?`, self) |
| `ASDM_CALREDUCTION` | `CalReduction` | `calReductionId` | — |
| `ASDM_CONFIGDESCRIPTION` | `ConfigDescription` | `configDescriptionId` | `antennaId` (`Array<Tag>`), `dataDescriptionId` (`Array<Tag>`), `switchCycleId` (`Array<Tag>`), `processorId` (`Tag`), `feedId` (`Array<Int>`), `assocConfigDescriptionId` (`Array<Tag>?`, self) |
| `ASDM_CORRELATORMODE` | `CorrelatorMode` | `correlatorModeId` | — |
| `ASDM_DATADESCRIPTION` | `DataDescription` | `dataDescriptionId` | `polOrHoloId` (`Tag` → `Polarization \| Holography`), `spectralWindowId` (`Tag`), `pulsarId` (`Tag?`) |
| `ASDM_DELAYMODELFIXEDPARAMETERS` | `DelayModelFixedParameters` | `delayModelFixedParametersId` | `execBlockId` (`Tag`) |
| `ASDM_DELAYMODELVARIABLEPARAMETERS` | `DelayModelVariableParameters` | `delayModelVariableParametersId` | `delayModelFixedParametersId` (`Tag`) |
| `ASDM_EXECBLOCK` | `ExecBlock` | `execBlockId` | `antennaId` (`Array<Tag>`), `sBSummaryId` (`Tag`), `scaleId` (`Tag?`) |
| `ASDM_FIELD` | `Field` | `fieldId` | `assocFieldId` (`Tag?` or legacy `Array<Tag>?`, self), `ephemerisId` (`Int?` or legacy `Tag?`), `sourceId` (`Int?`) |
| `ASDM_FLAG` | `Flag` | `flagId` | `antennaId` (`Array<Tag>`), `pairedAntennaId` (`Array<Tag>?`), `spectralWindowId` (`Array<Tag>?`) |
| `ASDM_HOLOGRAPHY` | `Holography` | `holographyId` | — |
| `ASDM_OBSERVATION` | `Observation` | `observationId` | — (opaque zero-payload) |
| `ASDM_POLARIZATION` | `Polarization` | `polarizationId` | — |
| `ASDM_POSTPROCESSING` | `PostProcessing` | `postProcessingId` | `execBlockId` (`Array<Tag>?`), `spectralWindowId` (`Array<Tag>?`) |
| `ASDM_PROCESSOR` | `Processor` | `processorId` | `modeId` (`Tag` → `CorrelatorMode \| AlmaRadiometer \| SquareLawDetector`), legacy `almaCorrelatorModeId` (`Tag` → `AlmaCorrelatorMode \| CorrelatorMode`) |
| `ASDM_PULSAR` | `Pulsar` | `pulsarId` | — |
| `ASDM_SBSUMMARY` | `SBSummary` | `sBSummaryId`, legacy `sbId` | — |
| `ASDM_SCALE` | `Scale` | `scaleId` | — |
| `ASDM_SPECTRALWINDOW` | `SpectralWindow` | `spectralWindowId` | `assocSpectralWindowId` (`Array<Tag>?`, self), `imageSpectralWindowId` (`Tag?`, self), `dopplerId` (`Int?`) |
| `ASDM_SQUARELAWDETECTOR` | `SquareLawDetector` | `squareLawDetectorId` | — |
| `ASDM_STATE` | `State` | `stateId` | — |
| `ASDM_STATION` | `Station` | `stationId` | — |
| `ASDM_SWITCHCYCLE` | `SwitchCycle` | `switchCycleId` | — |

#### Multi-row Integer / Legacy-String ID Entity Tables (8 domains)

| Table | Domain | Local ID column | Foreign keys | Composite key |
| --- | --- | --- | --- | --- |
| `ASDM_DOPPLER` | `Doppler` | `dopplerId` (`Int`) | `sourceId` (`Int`) | `(dopplerId, sourceId)` |
| `ASDM_EPHEMERIS` | `Ephemeris` | `ephemerisId` (`Int` or legacy `String`) | — | `(timeInterval, ephemerisId)` |
| `ASDM_FEED` | `Feed` | `feedId` (`Int`) | `antennaId`, `spectralWindowId`, `receiverId` (`Array<Int>`), legacy `beamId` (`Array<Tag>?`) | `(antennaId, spectralWindowId, timeInterval, feedId)` |
| `ASDM_FOCUSMODEL` | `FocusModel` | `focusModelId` (`Int` or legacy `String`) | `antennaId`, `assocFocusModelId` (`Int?`, self) | `(antennaId, focusModelId)` |
| `ASDM_POINTINGMODEL` | `PointingModel` | `pointingModelId` (`Int`) | `antennaId`, `assocPointingModelId` (`Int?`, self) | `(antennaId, pointingModelId)` |
| `ASDM_RECEIVER` | `Receiver` | `receiverId` (`Int`) | `spectralWindowId` | `(receiverId, spectralWindowId, timeInterval)` |
| `ASDM_SOURCE` | `Source` | `sourceId` (`Int`) | `spectralWindowId`, legacy `sourceParameterId` (`Int?`) | `(sourceId, timeInterval, spectralWindowId)` |
| `ASDM_SOURCEPARAMETER` | `SourceParameter` | `sourceParameterId` (`Int`) | `sourceId` (`Int`), `depSourceParameterId` (`Array<Int>?`, self) | `(sourceParameterId)` |

#### Leaf Calibration, Observation, and Event Tables (38 tables)

- **19 `Cal*` calibration tables** referencing `calDataId` (`CalData`) and
  `calReductionId` (`CalReduction`): `ASDM_CALAMPLI`, `ASDM_CALANTENNASOLUTIONS`
  (also `spectralWindowId`), `ASDM_CALAPPPHASE`, `ASDM_CALATMOSPHERE`,
  `ASDM_CALBANDPASS`, `ASDM_CALCURVE`, `ASDM_CALDELAY`, `ASDM_CALFLUX`,
  `ASDM_CALFOCUS`, `ASDM_CALFOCUSMODEL`, `ASDM_CALGAIN`, `ASDM_CALHOLOGRAPHY`,
  `ASDM_CALPHASE`, `ASDM_CALPOINTING`, `ASDM_CALPOINTINGMODEL`,
  `ASDM_CALPOSITION`, `ASDM_CALPRIMARYBEAM`, `ASDM_CALSEEING`, `ASDM_CALWVR`.
- **19 observation/measurement/event tables**: `ASDM_CALDEVICE`,
  `ASDM_DELAYMODEL`, `ASDM_FLAGCMD`, `ASDM_FOCUS`, `ASDM_FREQOFFSET`,
  `ASDM_GAINTRACKING`, `ASDM_HISTORY` (`execBlockId` or legacy `ExecBlockId`),
  `ASDM_MAIN` (`configDescriptionId` or legacy typo `configDesciptionId`,
  `fieldId`, `execBlockId`, `stateId` array), `ASDM_MODULATION`,
  `ASDM_POINTING`, `ASDM_SCAN`, `ASDM_SEEING`, `ASDM_SUBSCAN`, `ASDM_SYSCAL`,
  `ASDM_SYSPOWER`, `ASDM_TOTALPOWER` (`stateId` array), `ASDM_VLAWVR`,
  `ASDM_WVMCAL` (`inputAntennaId` array), `ASDM_WEATHER`.

## 2. Identity, Deduplication, and Remapping Rules

1. **Topological and SCC layering**: The 36 entity domains form an acyclic
   dependency graph except for self-references and the single 4-table strongly
   connected component `{SpectralWindow, Doppler, Source, SourceParameter}`
   (`SpectralWindow.dopplerId → Doppler.sourceId → Source.spectralWindowId`,
   plus legacy `Source ↔ SourceParameter`). Layers resolve bottom-up from roots
   to leaves.
2. **Exact canonical content identity**: Two entity definitions from *different*
   input namespaces merge into one shared output identity if and only if, after
   remapping all outside-SCC foreign keys, their non-key payload columns (and,
   under bisimulation partition refinement, their in-SCC references) are
   canonically equal (`-0.0` normalized to `+0.0`, NaNs canonicalized, array
   shapes and undefined cells distinguished).
3. **No intra-namespace collapse and no opaque deduplication**:
   - Entities within the *same* input namespace are never collapsed into one
     output ID; if a single namespace holds multiple indistinguishable entities,
     the entire equivalence class is split into singletons so cross-input
     matching is never ambiguous.
   - Tables with zero non-key payload columns (`ASDM_OBSERVATION`, legacy
     `ASDM_BEAM`, legacy single-column `ASDM_FOCUSMODEL` / `ASDM_EPHEMERIS`)
     never deduplicate across inputs.
4. **Deterministic ID allocation**: Each equivalence class keeps the numeric ID
   of its first introducing input whenever unused in that domain; colliding IDs
   allocate strictly above the current maximum in deterministic input and row
   order.
5. **Unbacked optional parent tables**: Real CASA exports (`importasdm(asis=...)`)
   commonly omit parent tables (for example, W49A has `ASDM_RECEIVER` and
   `ASDM_CALATMOSPHERE` without `ASDM_SPECTRALWINDOW`; M100 omits
   `ASDM_SPECTRALWINDOW`, `ASDM_CALDATA`, and `ASDM_CALREDUCTION`).
   - When a target defining table is absent from **all** inputs, its domain is
     *unbacked*: each `(namespace, raw_id)` receives a unique collision-free
     output ID, keeping all intra-namespace cross-table joins intact without
     fabricating absent tables or falsely merging unrelated inputs.
   - When a target defining table is present in **any** input, its domain is
     *backed*: every reference to that domain in every input must resolve to a
     defined row in that input's defining table. Missing or dangling references
     (including asymmetric absence where one input defines `ASDM_STATION` and
     another references `Station_0` without defining it) are rejected.
6. **Optional absent sentinels**:
   - Optional scalar tag columns preserve `""` and `"null_0"`.
   - Optional array tag columns preserve undefined cells (`None`) and empty
     arrays.
   - Optional integer foreign keys (`Field.ephemerisId`, `Field.sourceId`,
     `SpectralWindow.dopplerId`, `FocusModel.assocFocusModelId`,
     `PointingModel.assocPointingModelId`, legacy `Source.sourceParameterId`)
     preserve negative values (`-1`) and casacore's unwritten default `0` when
     `0` is not defined in that input's target table. Whenever any input uses
     `0` as an unwritten default against a backed domain, output real IDs in
     that domain reserve `0` so real entities never alias unwritten defaults.
7. **Leaf tables and composite keys**: After rewriting foreign keys, exact
   duplicate rows across distinct namespaces deduplicate. For strict
   composite-key tables (`ASDM_SCAN`, `ASDM_SUBSCAN`, `ASDM_WEATHER`, `ASDM_CAL*`,
   `ASDM_MAIN`, etc.), two rows sharing a remapped composite primary key with
   conflicting payloads are rejected. Append-only event/log tables
   (`ASDM_HISTORY`, `ASDM_FLAGCMD`, `ASDM_SEEING`) deduplicate exact cross-input
   duplicates without rejecting distinct entries sharing a timestamp.

## 3. Provenance Format (Version 2)

Every merged MSv2 containing ASDM subtables records:

- MAIN keyword **`CASA_RS_ASDM_PROVENANCE`** (`Record`):
  - `VERSION`: `Int32(2)`
  - `MODE`: `String("merged")`
  - `ROW_MAP_TABLE`: `String("CASA_RS_ASDM_PROVENANCE_ROWS")`
  - `INPUTS`: `Record` with `INPUT_1`, `INPUT_2`, … in writer order, each holding:
    - `MS`: source MS basename
    - `OBSERVATIONS`: `OBSERVATION_<source_id>` → `Int32(output_obs_id)`
    - `TABLES`: original `ASDM_*` keyword → conventional merged `ASDM_*` keyword
- Local casacore subtable **`CASA_RS_ASDM_PROVENANCE_ROWS`** (linked via MAIN
  `TableRef` keyword `././CASA_RS_ASDM_PROVENANCE_ROWS`):
  - `INPUT_INDEX` (`Int32`, 1-based matching `INPUT_<k>`)
  - `SOURCE_MS` (`String`)
  - `TABLE_NAME` (`String`, conventional `ASDM_*` name)
  - `SOURCE_ROW` (`Int32`, 0-based row in original input)
  - `OUTPUT_ROW` (`Int32`, 0-based row in merged output table)
  - `SOURCE_ID` (`String`, source primary tag/ID or `""` for leaf tables)
  - `OUTPUT_ID` (`String`, remapped output primary tag/ID or `""`)
  - `DEDUPLICATED` (`Bool`, `true` when merged into an existing shared output row)

All table references are relative (`././...`), so relocated outputs reopen
cleanly in casacore and CASA 6.7.6.14 without touching original inputs.

## 4. Migration and Repeated Concatenation

- **Legacy 1.1 separated inputs**: MSs produced by `casa-rs` 1.1 carry a v1
  `CASA_RS_ASDM_PROVENANCE` record (without `VERSION`) and per-input
  `CASA_RS_INPUT_<k>_ASDM_*` subtables. Passing a 1.1 MS to `concat` — either
  alone (`concat(vis=[old.ms], concatvis=migrated.ms)`) or together with new
  inputs (`concat(vis=[old.ms, extra.ms], concatvis=merged.ms)`), or via
  in-place replacement — expands each `INPUT_k` into its own logical namespace,
  merges all namespaces into conventional `ASDM_*` subtables with v2 provenance,
  and removes all `CASA_RS_INPUT_*` subtables and keywords.
- **Repeated merges of v2 outputs**: Concatenating an already-merged v2 MS with
  additional inputs treats its conventional `ASDM_*` tables as one consistent
  namespace and composes its `CASA_RS_ASDM_PROVENANCE_ROWS` and observation
  maps so every original leaf input row maps directly to its final output row
  and identity.

## 5. Failure Atomicity and Performance

- All validation and ASDM subtable writing occur inside a private staging
  directory before publication (`publish_new` or `Replacement::publish`). Any
  unsupported table, incompatible schema, unresolved reference, duplicate or
  conflicting primary key, non-local/symlink/nested/linked table, or corrupt
  provenance aborts cleanly with no partial output and leaves existing
  replacement targets untouched.
- When no input carries ASDM tables or provenance, the ASDM merger returns
  immediately with zero allocations and zero disk I/O, leaving MAIN visibility
  concatenation unaffected.
