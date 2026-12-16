# Running the 1.0 CASA Guides

Truth class: current descriptive
Last reality check: 2026-12-16
Verification: `python3 tools/tutorial-parity/run_tutorial_parity.py --check`

Start with the [ALMA disk simulation](sim_alma_ppdisk.py) to make an
observation from a FITS model. The model is included in the repository.
For real data, try [First Look at Image Analysis](alma_first_look_image_analysis.py).
Each Python file includes the explanatory cells and a link to the source
revision of the [NRAO CASA Guide](https://casaguides.nrao.edu/index.php/Main_Page).

## Run the disk example

Use a checkout of this release and a Python environment with
[`casa-rs-python` and the measures data](../docs/install.md). For plots,
install the `plot` extra. The checkout includes the antenna configuration
and FITS model. From the root of the checkout, run

```sh
repo="$PWD"
mkdir -p "$repo/target"
work="$(mktemp -d "$repo/target/ppdisk.XXXXXXXX")"
cp "$repo/libs/casacore/casa-images/tests/data/ppdisk672_GHz_50pc.fits" "$work/"
export CASA_RS_TUTORIAL_ANTENNALIST="$repo/libs/casa/casa-simulation/tests/data/readantenna/alma.out20.cfg"
(cd "$work" && python "$repo/tutorials/sim_alma_ppdisk.py")
```

The default engine is `casars.tasks` and `casars.tools`. To use a notebook,
install Jupytext and run the following command. Open the notebook in
`$work` with the same Python environment. Use a fresh copy of the model
and an empty project directory for each run.

```sh
jupytext --to ipynb --output "$work/disk.ipynb" tutorials/sim_alma_ppdisk.py
```

**Use disposable working directories.** The guides exercise flagging,
calibration and overwrite operations. They can remove existing products
under familiar names. Keep your original observations elsewhere. See the
[registry](../tools/tutorial-parity/registry.json) for archive URLs,
checksums where available, and required paths by tutorial ID.

## Reproduce a comparison

Follow the [1.0 paired run instructions and limitations](../docs/tutorial-parity/rc3.md).
The runner uses separate working directories for CASA 6.7.6.14 and
`casa-rs`. It writes raw logs, per-product comparisons and an HTML report.
The [original conversion results](https://github.com/bglenden/casa-rs/blob/9af60742180a3874d984f915ccecee9d9354815b/tutorials/README.md)
describe an earlier development build. The 1.0 report preserves each
failure even where the cause is known.

## Tutorial inventory

There are 20 scripts in this release. “Implemented” means the script is
present. Some steps require features outside 1.0 and some comparisons
remain open. The reference entry and nine planned 1.1 scripts are listed
for orientation. See [#2769](https://github.com/bglenden/casa-rs/issues/2769)
for the full inventory and acceptance criteria.

| ID | Script | Phase | Tranche | Status |
| --- | --- | --- | --- | --- |
| `sim_alma_ppdisk` | [sim_alma_ppdisk.py](sim_alma_ppdisk.py) | 1.0 | Tranche 1 | Implemented |
| `alma_first_look_image_analysis` | [alma_first_look_image_analysis.py](alma_first_look_image_analysis.py) | 1.0 | Tranche 1 | Implemented |
| `alma_first_look_imaging` | [alma_first_look_imaging.py](alma_first_look_imaging.py) | 1.0 | Tranche 1 | Implemented |
| `vla_3c391_continuum_mosaic` | [vla_3c391_continuum_mosaic.py](vla_3c391_continuum_mosaic.py) | 1.0 | Tranche 1 | Implemented |
| `alma_first_look_selfcal` | [alma_first_look_selfcal.py](alma_first_look_selfcal.py) | 1.0 | Tranche 2 | Implemented |
| `alma_automasking_twhya` | [alma_automasking_twhya.py](alma_automasking_twhya.py) | 1.0 | Tranche 2 | Implemented |
| `alma_sunspot_band6_feathering` | [alma_sunspot_band6_feathering.py](alma_sunspot_band6_feathering.py) | 1.0 | Tranche 3 | Implemented |
| `alma_m100_data_weights` | [alma_m100_data_weights.py](alma_m100_data_weights.py) | 1.0 | Tranche 4 | Implemented |
| `alma_m100_band3_combine` | [alma_m100_band3_combine.py](alma_m100_band3_combine.py) | 1.0 / 1.1 | Tranche 4 | Implemented |
| `alma_m100_band3_singledish` | [alma_m100_band3_singledish.py](alma_m100_band3_singledish.py) | 1.0 / 1.1 | Tranche 4 | Implemented |
| `vla_self_calibration` | [vla_self_calibration.py](vla_self_calibration.py) | 1.0 | Tranche 5 | Implemented |
| `vla_3c75_polarization` | [vla_3c75_polarization.py](vla_3c75_polarization.py) | 1.0 | Tranche 5 | Implemented |
| `vla_w49a_data_combination` | [vla_w49a_data_combination.py](vla_w49a_data_combination.py) | 1.0 | Tranche 3 | Implemented |
| `vla_g55_flagging` | [vla_g55_flagging.py](vla_g55_flagging.py) | 1.0 | Tranche 3 | Implemented |
| `vla_g192_bandpass_slope` | [vla_g192_bandpass_slope.py](vla_g192_bandpass_slope.py) | 1.0 | Tranche 3 | Implemented |
| `vla_3c129_pband_continuum` | [vla_3c129_pband_continuum.py](vla_3c129_pband_continuum.py) | 1.0 | Tranche 5 | Implemented |
| `vla_mg0414_pband_line` | [vla_mg0414_pband_line.py](vla_mg0414_pband_line.py) | 1.0 | Tranche 5 | Implemented |
| `sim_vla_ppdisk` | [sim_vla_ppdisk.py](sim_vla_ppdisk.py) | 1.0 | Tranche 2 | Implemented |
| `sim_alma_simalma` | [sim_alma_simalma.py](sim_alma_simalma.py) | 1.0 | Tranche 2 | Implemented |
| `sim_aca` | [sim_aca.py](sim_aca.py) | 1.0 | Tranche 2 | Implemented |
| `sim_corruptions_tool` | `sim_corruptions_tool.py` | 1.0 | Reference | Reference only |
| `alma_first_look_line_imaging` | `alma_first_look_line_imaging.py` | 1.1 | 1.1 | Pending |
| `alma_antennae_band7_imaging` | `alma_antennae_band7_imaging.py` | 1.1 | 1.1 | Pending |
| `alma_iras16293_band9_imaging` | `alma_iras16293_band9_imaging.py` | 1.1 | 1.1 | Pending |
| `alma_3c286_band6_polarization` | `alma_3c286_band6_polarization.py` | 1.1 | 1.1 | Pending |
| `alma_renormalization` | `alma_renormalization.py` | 1.1 | 1.1 | Pending |
| `vla_irc10216_spectral_line` | `vla_irc10216_spectral_line.py` | 1.1 | 1.1 | Pending |
| `vla_leda44055_hi21cm_line` | `vla_leda44055_hi21cm_line.py` | 1.1 | 1.1 | Pending |
| `vla_g55_imaging` | `vla_g55_imaging.py` | 1.1 | 1.1 | Pending |
| `vla_sgra_source_subtraction` | `vla_sgra_source_subtraction.py` | 1.1 | 1.1 | Pending |
