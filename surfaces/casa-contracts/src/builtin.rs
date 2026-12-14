// SPDX-License-Identifier: LGPL-3.0-or-later
//! Checked built-in aggregate catalog for every current configurable surface.

use std::sync::OnceLock;

use crate::{SurfaceCatalogBundle, SurfaceContractBundle};

const PARAMETER_CATALOG_JSON: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/resources/parameter-catalog.json"
));
const PARAMETER_SURFACES_JSON: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/resources/parameter-surfaces.json"
));

#[cfg(casa_generated_surfaces)]
struct GeneratedSurface {
    id: &'static str,
    json: &'static str,
    parsed: OnceLock<Result<SurfaceContractBundle, String>>,
}

#[cfg(casa_generated_surfaces)]
include!(concat!(env!("OUT_DIR"), "/embedded_surfaces.rs"));

/// Return the validated aggregate built into this library.
pub fn builtin_surface_catalog() -> Result<&'static SurfaceCatalogBundle, String> {
    static BUILTIN: OnceLock<Result<SurfaceCatalogBundle, String>> = OnceLock::new();
    BUILTIN
        .get_or_init(|| {
            #[cfg(casa_generated_surfaces)]
            {
                crate::catalog_parse::parse(PARAMETER_CATALOG_JSON, PARAMETER_SURFACES_JSON)
            }
            #[cfg(not(casa_generated_surfaces))]
            {
                crate::build_catalog::parse_and_validate(
                    PARAMETER_CATALOG_JSON,
                    PARAMETER_SURFACES_JSON,
                )
            }
        })
        .as_ref()
        .map_err(Clone::clone)
}

/// Return one self-contained surface bundle with only its referenced concepts.
///
/// When build-time validation succeeds, the generated bundle is parsed once per
/// process. Other builds retain target-side validation.
pub fn builtin_surface_bundle(id: &str) -> Result<SurfaceContractBundle, String> {
    #[cfg(casa_generated_surfaces)]
    {
        let surface = GENERATED_SURFACES
            .iter()
            .find(|surface| surface.id == id)
            .ok_or_else(|| format!("unknown configurable surface {id:?}"))?;
        surface
            .parsed
            .get_or_init(|| {
                serde_json::from_str(surface.json).map_err(|error| {
                    format!(
                        "parse generated parameter surface {:?}: {error}",
                        surface.id
                    )
                })
            })
            .as_ref()
            .cloned()
            .map_err(Clone::clone)
    }
    #[cfg(not(casa_generated_surfaces))]
    {
        builtin_surface_catalog()?
            .embedded_surface(id)
            .ok_or_else(|| format!("unknown configurable surface {id:?}"))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use crate::{
        CELL_CONCEPT_ID, IMSIZE_CONCEPT_ID, OVERWRITE_CONCEPT_ID, ParameterRole, ParameterType,
        ParameterValue, Predicate, ResourceKind, RunProductSource, SemanticRevision, SurfaceKind,
        SurfaceProductContract, ValueAdapter,
    };

    use super::*;

    #[test]
    fn generated_surfaces_match_the_validated_aggregate() {
        let catalog = builtin_surface_catalog().unwrap();
        for surface in &catalog.surfaces {
            let expected = catalog.embedded_surface(surface.id()).unwrap();
            assert_eq!(
                builtin_surface_bundle(surface.id()).unwrap(),
                expected,
                "{}",
                surface.id()
            );
        }
        assert!(
            builtin_surface_bundle("not-a-task")
                .unwrap_err()
                .contains("unknown configurable surface")
        );
    }

    #[test]
    fn builtins_cover_exact_current_configurable_catalog() {
        let catalog = builtin_surface_catalog().expect("valid built-in parameter catalog");
        assert!(
            catalog
                .surfaces
                .iter()
                .all(|surface| surface.kind() == SurfaceKind::Task)
        );
        let ids = catalog
            .surfaces
            .iter()
            .map(|surface| surface.id())
            .collect::<BTreeSet<_>>();
        assert_eq!(ids.len(), catalog.surfaces.len());
        assert!(ids.contains("msexplore"));
        assert!(ids.contains("msconvert"));
        assert!(ids.contains("imstat"));
        assert!(ids.contains("tsdimaging"));
        assert!(!ids.contains("imexplore"));
        assert!(!ids.contains("tablebrowser"));
        assert!(!ids.contains("casars"));
        // CASA 6 has no plotcal; casa-rs retired its own (#931).
        assert!(!ids.contains("plotcal"));
    }

    #[test]
    fn explicit_and_simulation_geometry_keep_distinct_domains() {
        let catalog = builtin_surface_catalog().unwrap();
        let imsize = catalog
            .catalog
            .concepts
            .iter()
            .find(|concept| concept.id.as_str() == IMSIZE_CONCEPT_ID)
            .unwrap();
        // CASA's tclean takes one size for both axes, alone or as a
        // one-element list (its default `[100]`), or the two sizes.
        assert!(matches!(
            imsize.value_domain,
            ParameterType::Array {
                min_items: 1,
                max_items: Some(2),
                allow_scalar: true,
                ..
            }
        ));
        let cell = catalog
            .catalog
            .concepts
            .iter()
            .find(|concept| concept.id.as_str() == CELL_CONCEPT_ID)
            .unwrap();
        // Its cell default is `[]`, which the run refuses as CASA does.
        assert!(matches!(
            cell.value_domain,
            ParameterType::Array {
                min_items: 0,
                max_items: Some(2),
                allow_scalar: true,
                ..
            }
        ));
        let mut imsize_bindings = 0;
        let mut cell_bindings = 0;
        for surface in &catalog.surfaces {
            for binding in surface
                .bindings()
                .iter()
                .filter(|binding| binding.name == "imsize")
            {
                // sdintimaging shares the empty single-dish size default,
                // but uses tclean's array-valued cell, unlike tsdimaging.
                if matches!(surface.id(), "tsdimaging" | "sdintimaging") {
                    assert_eq!(
                        binding.concept.id.as_str(),
                        format!("single_dish.{}", binding.name)
                    );
                    assert_eq!(
                        binding.default,
                        crate::DefaultSpec::Literal {
                            value: ParameterValue::Array(Vec::new()),
                        }
                    );
                    continue;
                } else if matches!(surface.id(), "simanalyze" | "simalma") {
                    assert_eq!(binding.concept.id.as_str(), "simulation.analysis.imsize");
                    assert_eq!(
                        binding.default,
                        crate::DefaultSpec::Literal {
                            value: ParameterValue::Array(if surface.id() == "simalma" {
                                vec![128_i64.into(), 128_i64.into()]
                            } else {
                                vec![0_i64.into(), 0_i64.into()]
                            }),
                        }
                    );
                    continue;
                }
                assert_eq!(binding.concept, imsize.reference());
                imsize_bindings += 1;
            }
            for binding in surface
                .bindings()
                .iter()
                .filter(|binding| binding.name == "cell")
            {
                if surface.id() == "tsdimaging" {
                    assert_eq!(
                        binding.concept.id.as_str(),
                        format!("single_dish.{}", binding.name)
                    );
                    assert_eq!(
                        binding.default,
                        crate::DefaultSpec::Literal {
                            value: ParameterValue::String(String::new()),
                        }
                    );
                    continue;
                } else if matches!(surface.id(), "simanalyze" | "simalma") {
                    assert_eq!(
                        binding.concept.id.as_str(),
                        if surface.id() == "simalma" {
                            "simulation.alma.cell"
                        } else {
                            "simulation.analysis.cell"
                        }
                    );
                    assert_eq!(
                        binding.default,
                        crate::DefaultSpec::Literal {
                            value: ParameterValue::String(String::new()),
                        }
                    );
                    continue;
                }
                assert_eq!(binding.concept, cell.reference());
                if surface.id() == "sdintimaging" {
                    assert_eq!(
                        binding.default,
                        crate::DefaultSpec::Literal {
                            value: ParameterValue::Array(Vec::new()),
                        }
                    );
                }
                cell_bindings += 1;
            }
        }
        assert_eq!(imsize_bindings, 3);
        assert_eq!(cell_bindings, 4);
    }

    #[test]
    fn shared_selectors_use_one_canonical_absence_value_and_adapter() {
        let catalog = builtin_surface_catalog().unwrap();
        for surface in &catalog.surfaces {
            for binding in surface.bindings().iter().filter(|binding| {
                binding.concept.id.as_str().starts_with("ms.selection.")
                    || binding.concept.id.as_str().starts_with("image.selection.")
            }) {
                let crate::DefaultSpec::Literal {
                    value: ParameterValue::String(default),
                } = &binding.default
                else {
                    continue;
                };
                // A surface that mimics a CASA task takes CASA's absence,
                // `''`; the others spell it `none` (#931). Either way the
                // provider omits it.
                let absence = if surface.casa_task().is_some() {
                    ""
                } else {
                    "none"
                };
                let adapter = binding
                    .projections
                    .provider
                    .as_ref()
                    .map(|projection| &projection.adapter);
                // These transform and single-dish selectors still omit the absent value
                // after their domains widened to accept CASA variants.
                let transform_variant =
                    matches!(surface.id(), "mstransform" | "split" | "hanningsmooth")
                        && matches!(
                            binding.name.as_str(),
                            "field" | "spw" | "scan" | "antenna" | "timerange"
                        );
                let single_dish_timerange = matches!(
                    surface.id(),
                    "sdsmooth" | "sdbaseline" | "sdfit" | "sdatmcor"
                ) && binding.name == "timerange";
                if transform_variant || single_dish_timerange {
                    assert_eq!(default, absence, "{}.{}", surface.id(), binding.name);
                    assert_eq!(
                        adapter,
                        Some(&crate::ValueAdapter::OmitNone),
                        "{}.{}",
                        surface.id(),
                        binding.name
                    );
                } else if binding.concept.semantic_revision.0 > 1 {
                    assert_eq!(
                        adapter,
                        Some(&crate::ValueAdapter::Identity),
                        "{}.{}",
                        surface.id(),
                        binding.name
                    );
                } else if binding.unimplemented.is_none() && default == absence {
                    assert_eq!(
                        adapter,
                        Some(&crate::ValueAdapter::OmitNone),
                        "{}.{}",
                        surface.id(),
                        binding.name
                    );
                }
                if surface.casa_task().is_none() {
                    assert_ne!(default, "", "{}.{}", surface.id(), binding.name);
                }
            }
        }
    }

    /// CASA's parameters are the consent (#931): a task replaces a product
    /// only when `overwrite` is true, so every `overwrite` binding has
    /// CASA's default. The inventory lists each surface, so adding one is a
    /// deliberate change.
    #[test]
    fn every_overwrite_binding_has_casas_default() {
        // CASA 6.7.6 output replacement defaults. Feather replaces without
        // exposing an overwrite parameter.
        let casa = BTreeMap::from([
            ("appendantab", false),
            ("conjugatevis", false),
            ("exportfits", false),
            ("feather", true),
            ("getantposalma", false),
            ("getcalmodvla", false),
            ("getephemtable", false),
            ("imcollapse", false),
            ("imdev", false),
            ("imfit", false),
            ("importasdm", false),
            ("importfits", false),
            ("impbcor", false),
            ("impv", false),
            ("imrebin", false),
            ("imregrid", false),
            ("imsmooth", false),
            ("imsubimage", false),
            ("listobs", false),
            ("makemask", false),
            ("simobserve", true),
            ("simalma", false),
            ("sdcal", false),
            ("sdgaincal", false),
            ("sdsmooth", false),
            ("sdbaseline", false),
            ("sdfit", false),
            ("sdatmcor", false),
            ("sdfixscan", false),
            ("specflux", false),
            ("specsmooth", false),
            ("tsdimaging", false),
            ("simanalyze", true),
        ]);
        // casa-rs's own `overwrite` on CASA tasks that have none, and on the
        // casa-rs tasks that require explicit permission to replace outputs.
        let extras = BTreeSet::from([
            "accor",
            "applycal",
            "bandpass",
            "blcal",
            "calibrate",
            "fluxscale",
            "fringefit",
            "gaincal",
            "gencal",
            "getjyperkalma",
            "immath",
            "immoments",
            "msconvert",
            "msexplore",
            "plotms",
        ]);
        let catalog = builtin_surface_catalog().expect("valid built-in parameter catalog");
        let mut found = BTreeSet::new();
        for surface in &catalog.surfaces {
            for binding in surface
                .bindings()
                .iter()
                .filter(|binding| binding.concept.id.as_str() == OVERWRITE_CONCEPT_ID)
            {
                let id = surface.id();
                assert!(found.insert(id), "{id} has one overwrite binding");
                let expected = casa.get(id).copied().unwrap_or_else(|| {
                    assert!(extras.contains(id), "{id} is missing from the inventory");
                    false
                });
                assert_eq!(
                    binding.default,
                    crate::DefaultSpec::Literal {
                        value: ParameterValue::Bool(expected)
                    },
                    "{id}.{}",
                    binding.name
                );
            }
        }
        let listed = casa.keys().copied().chain(extras).collect::<BTreeSet<_>>();
        assert_eq!(found, listed, "update the inventory intentionally");
    }

    #[test]
    fn simobserve_has_casas_parameters_in_casas_order_for_the_current_contract_only() {
        let catalog = builtin_surface_catalog().expect("valid built-in parameter catalog");
        let surface = catalog.surface("simobserve").unwrap();
        assert_eq!(surface.contract_version(), 9);
        assert_eq!(surface.casa_task(), Some("simobserve"));
        let names: Vec<&str> = surface
            .bindings()
            .iter()
            .map(|binding| binding.name.as_str())
            .collect();
        assert_eq!(
            names,
            [
                "project",
                "skymodel",
                "inbright",
                "indirection",
                "incell",
                "incenter",
                "inwidth",
                "complist",
                "compwidth",
                "comp_nchan",
                "setpointings",
                "ptgfile",
                "integration",
                "direction",
                "mapsize",
                "maptype",
                "pointingspacing",
                "caldirection",
                "calflux",
                "obsmode",
                "refdate",
                "hourangle",
                "totaltime",
                "antennalist",
                "sdantlist",
                "sdant",
                "outframe",
                "thermalnoise",
                "user_pwv",
                "t_ground",
                "t_sky",
                "tau0",
                "seed",
                "leakage",
                "correlator",
                "graphics",
                "verbose",
                "overwrite",
                "outformat",
            ]
        );
        // CASA's parameters in CASA's order are followed by casa-rs's keyword-only control.
        for binding in surface.bindings() {
            assert_eq!(binding.active_when, Predicate::Always, "{}", binding.name);
            assert!(
                !matches!(binding.default, crate::DefaultSpec::Required),
                "{} has a default",
                binding.name
            );
            if binding.name == "outformat" {
                assert!(binding.projections.python.as_ref().unwrap().keyword_only);
            }
        }
    }

    #[test]
    fn imager_wide_field_controls_share_one_catalog_owned_surface() {
        let catalog = builtin_surface_catalog().unwrap();
        let surface = catalog.surface("tclean").unwrap();
        assert!(catalog.surface("imager").is_none());
        assert!(builtin_surface_bundle("imager").is_err());
        assert_eq!(surface.casa_task(), Some("tclean"));
        assert_eq!(surface.contract_version(), 42);
        assert_eq!(surface.bindings().len(), 114);
        for name in ["scan", "observation", "antenna", "timerange"] {
            let binding = surface
                .bindings()
                .iter()
                .find(|binding| binding.name == name)
                .unwrap();
            assert!(binding.unimplemented.is_none(), "{name}");
            // Revision 3 keeps revision 2's exact text, one per
            // MeasurementSet of the vis list or one for all.
            assert_eq!(binding.concept.semantic_revision.0, 3);
            assert_eq!(
                binding.default,
                crate::DefaultSpec::Literal {
                    value: ParameterValue::String(String::new()),
                }
            );
            assert_eq!(
                catalog
                    .catalog
                    .concept(&binding.concept)
                    .unwrap()
                    .normalization,
                crate::NormalizationRule::Identity
            );
        }
        for binding in surface.bindings() {
            let concept = catalog
                .catalog
                .concept(&binding.concept)
                .unwrap_or_else(|| panic!("missing imager concept for {}", binding.name));
            assert!(!concept.casa_name.is_empty(), "{}.casa_name", binding.name);
            assert!(
                !concept.documentation.summary.is_empty(),
                "{}.documentation",
                binding.name
            );
            assert!(binding.projections.cli.is_some(), "{}.cli", binding.name);
            assert!(
                binding.projections.provider.is_some(),
                "{}.provider",
                binding.name
            );
            assert!(
                binding.projections.python.is_some(),
                "{}.python",
                binding.name
            );
        }
        let gridder = |name: &str| Predicate::Equals {
            parameter: "gridder".to_string(),
            value: ParameterValue::String(name.to_string()),
        };
        let awproject = gridder("awproject");
        for name in ["aw_cf_source", "cf_resident_mb"] {
            let binding = surface
                .bindings()
                .iter()
                .find(|binding| binding.name == name)
                .unwrap_or_else(|| panic!("missing imager AWProject binding {name}"));
            assert_eq!(binding.active_when, awproject, "{name}");
            assert_eq!(
                binding.projections.presentation.group, "Advanced Wide-Field",
                "{name}"
            );
            assert!(binding.projections.presentation.advanced, "{name}");
            assert!(binding.projections.cli.is_some(), "{name}");
            assert!(binding.projections.python.is_some(), "{name}");
        }

        // CASA's parameters are always active, as CASA's tclean takes them
        // whatever the gridder; the request ignores the ones a gridder does
        // not read.
        for name in [
            "normtype",
            "usepointing",
            "wprojplanes",
            "pointingoffsetsigdev",
            "facets",
            "cfcache",
        ] {
            let binding = surface
                .bindings()
                .iter()
                .find(|binding| binding.name == name)
                .unwrap_or_else(|| panic!("missing imager binding {name}"));
            assert_eq!(binding.active_when, Predicate::Always, "{name}");
        }

        let precision = surface
            .bindings()
            .iter()
            .find(|binding| binding.name == "gridprecision")
            .expect("missing imager grid precision binding");
        assert_eq!(
            precision.default,
            crate::DefaultSpec::Literal {
                value: ParameterValue::String("auto".to_string()),
            }
        );
        // A provider's request fields are its parameters' names.
        for binding in surface.bindings() {
            let provider = binding.projections.provider.as_ref().expect("provider");
            assert_eq!(provider.field, binding.name);
        }

        for name in ["uvrange", "intent", "stokes"] {
            assert!(
                surface
                    .bindings()
                    .iter()
                    .any(|binding| binding.name == name),
                "missing canonical selection binding {name}"
            );
        }
        let stokes = surface
            .bindings()
            .iter()
            .find(|binding| binding.name == "stokes")
            .unwrap();
        assert_eq!(stokes.concept.id.as_str(), "image.selection.stokes");
    }

    #[test]
    fn repeated_builtin_names_share_a_concept_or_carry_a_homonym_review() {
        let catalog = builtin_surface_catalog().unwrap();
        let mut grouped = BTreeMap::<
            String,
            BTreeMap<crate::ParameterConceptRef, Vec<(&str, &crate::SurfaceParameterBinding)>>,
        >::new();
        for surface in &catalog.surfaces {
            for binding in surface.bindings() {
                grouped
                    .entry(binding.name.clone())
                    .or_default()
                    .entry(binding.concept.clone())
                    .or_default()
                    .push((surface.id(), binding));
            }
        }
        for (name, concepts) in grouped {
            for (position, (concept, bindings)) in concepts.into_iter().enumerate() {
                let reviews = bindings
                    .iter()
                    .filter(|(_, binding)| binding.reviewed_homonym.is_some())
                    .count();
                assert_eq!(
                    reviews,
                    usize::from(position > 0),
                    "{name}.{} must carry exactly one concept-level review when it differs from the lexical baseline",
                    concept.id
                );
            }
        }
    }

    #[test]
    fn exact_semantic_duplicates_share_one_concept() {
        let catalog = builtin_surface_catalog().unwrap();
        let binding = |surface: &str, name: &str| {
            catalog
                .surface(surface)
                .unwrap()
                .bindings()
                .iter()
                .find(|binding| binding.name == name)
                .unwrap()
        };
        for (surfaces, name, expected, reviewed_surface) in [
            (
                &[
                    "applycal",
                    "bandpass",
                    "calibrate",
                    "fluxscale",
                    "gaincal",
                    "gencal",
                ][..],
                "output",
                "calibration.report.output",
                None,
            ),
            (
                &["msexplore"][..],
                "output",
                "measurementset.summary.output",
                Some("msexplore"),
            ),
            (&["split"][..], "width", "ms.transform.width", Some("split")),
        ] {
            for surface in surfaces {
                let binding = binding(surface, name);
                assert_eq!(binding.concept.id.as_str(), expected, "{surface}.{name}");
                assert_eq!(
                    binding.reviewed_homonym.is_some(),
                    reviewed_surface == Some(*surface),
                    "{surface}.{name} must carry homonym evidence only on the shared concept's representative"
                );
            }
        }
    }

    #[test]
    fn importvla_archivefiles_is_a_path_list_required_when_the_task_runs() {
        let catalog = builtin_surface_catalog().unwrap();
        let concept = catalog
            .catalog
            .concepts
            .iter()
            .find(|concept| concept.id.as_str() == "parameter.archivefiles")
            .unwrap();
        // CASA's default is the empty list (#931), so the list is required
        // when the task runs rather than by the domain.
        assert_eq!(concept.semantic_revision, SemanticRevision(3));
        assert_eq!(
            concept.value_domain,
            ParameterType::Array {
                element: Box::new(ParameterType::Path {
                    resource_kind: Some(ResourceKind::Archive),
                }),
                min_items: 0,
                max_items: None,
                allow_scalar: true,
            }
        );

        let surface = catalog.surface("importvla").unwrap();
        assert_eq!(surface.contract_version(), 7);
        let archivefiles = surface
            .bindings()
            .iter()
            .find(|binding| binding.name == "archivefiles")
            .unwrap();
        assert_eq!(archivefiles.required_when, Predicate::Always);
        assert_eq!(
            archivefiles.projections.provider.as_ref().unwrap().adapter,
            ValueAdapter::StringListCsv
        );
        let outformat = surface
            .bindings()
            .iter()
            .find(|binding| binding.name == "outformat")
            .unwrap();
        assert!(outformat.projections.python.as_ref().unwrap().keyword_only);
    }

    #[test]
    fn ambiguous_role_names_remain_explicit_concepts() {
        let catalog = builtin_surface_catalog().unwrap();
        let concept_ids = |name: &str| {
            catalog
                .surfaces
                .iter()
                .flat_map(|surface| surface.bindings())
                .filter(|binding| binding.name == name)
                .map(|binding| binding.concept.id.as_str().to_string())
                .collect::<BTreeSet<_>>()
        };
        assert_eq!(
            concept_ids("vis"),
            [
                "data.input.vis",
                "data.output.vis",
                "plotms.vis",
                "simulation.analysis.vis"
            ]
            .into_iter()
            .map(str::to_string)
            .collect()
        );
        assert_eq!(
            concept_ids("imagename"),
            [
                "image.input.imagename",
                "image.output.imagename",
                "simulation.analysis.imagename"
            ]
            .into_iter()
            .map(str::to_string)
            .collect()
        );
        assert_eq!(
            concept_ids("width"),
            [
                "imager.width",
                "impv.width",
                "ms.transform.width",
                "plotms.width",
                "regridms.width",
                "single_dish.sky.width",
                "single_dish.width",
                "specsmooth.width",
            ]
            .into_iter()
            .map(str::to_string)
            .collect()
        );
        assert_eq!(
            concept_ids("mode"),
            [
                "calibrate.mode",
                "flagdata.mode",
                "flagmanager.mode",
                "imhead.mode",
                "imhistory.mode",
                "immath.mode",
                "impbcor.mode",
                "impv.mode",
                "makemask.mode",
                "msuvbin.mode",
                "regridms.mode",
                "single_dish.mode",
                "single_dish.sdfixscan.mode",
                "vishead.mode",
            ]
            .into_iter()
            .map(str::to_string)
            .collect()
        );

        let role = |id: &str| {
            catalog
                .catalog
                .concepts
                .iter()
                .find(|concept| concept.id.as_str() == id)
                .unwrap()
                .semantic_role
        };
        assert_eq!(role("data.input.vis"), ParameterRole::InputData);
        assert_eq!(role("data.output.vis"), ParameterRole::OutputData);
        assert_eq!(role("image.input.imagename"), ParameterRole::InputData);
        assert_eq!(role("image.output.imagename"), ParameterRole::OutputData);
        assert_eq!(role("plotms.vis"), ParameterRole::InputData);
        assert_eq!(role("plotms.width"), ParameterRole::Presentation);
        for id in concept_ids("width")
            .into_iter()
            .chain(concept_ids("mode"))
            .filter(|id| id != "plotms.width")
        {
            assert_eq!(role(&id), ParameterRole::Algorithm);
        }
    }

    #[test]
    fn every_surface_explicitly_classifies_its_products() {
        let catalog = builtin_surface_catalog().unwrap();
        for surface in &catalog.surfaces {
            // Signature compatibility reserves default-only parameters for
            // unimplemented CASA features. A refusal cannot declare a product.
            let output_parameters = surface
                .bindings()
                .iter()
                .filter(|binding| binding.unimplemented.is_none())
                .filter(|binding| {
                    catalog
                        .catalog
                        .concept(&binding.concept)
                        .is_some_and(|concept| concept.semantic_role == ParameterRole::OutputData)
                })
                .map(|binding| binding.name.as_str())
                .collect::<BTreeSet<_>>();
            match &surface.execution().products {
                SurfaceProductContract::NoProducts => assert!(
                    output_parameters.is_empty(),
                    "{} has output bindings but declares no products: {output_parameters:?}",
                    surface.id()
                ),
                SurfaceProductContract::Declared { products } => {
                    assert!(
                        !products.is_empty(),
                        "{} has an empty product declaration",
                        surface.id()
                    );
                    let ids = products
                        .iter()
                        .map(|product| product.id.as_str())
                        .collect::<BTreeSet<_>>();
                    assert_eq!(
                        ids.len(),
                        products.len(),
                        "{} has duplicate product IDs",
                        surface.id()
                    );
                    let parameter_sources = products
                        .iter()
                        .filter_map(|product| match &product.source {
                            RunProductSource::Parameter { parameter } => Some(parameter.as_str()),
                            RunProductSource::DecodedArtifacts => None,
                        })
                        .collect::<BTreeSet<_>>();
                    // Some tasks name products in the managed result,
                    // including the moment images derived from outfile.
                    let decoded = products.iter().any(|product| {
                        matches!(product.source, RunProductSource::DecodedArtifacts)
                    });
                    assert_eq!(
                        decoded,
                        matches!(
                            surface.id(),
                            "tclean"
                                | "deconvolve"
                                | "sdintimaging"
                                | "simobserve"
                                | "simanalyze"
                                | "simalma"
                                | "tsdimaging"
                                | "plotms"
                                | "immoments"
                                | "predictcomp"
                                | "widebandpbcor"
                        ),
                        "{} product sources",
                        surface.id()
                    );
                    if !decoded {
                        assert_eq!(
                            parameter_sources,
                            output_parameters,
                            "{} product descriptors drifted from output bindings",
                            surface.id()
                        );
                    }
                }
            }
        }
    }
}
