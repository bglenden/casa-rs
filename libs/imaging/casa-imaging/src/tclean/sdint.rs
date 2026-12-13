// SPDX-License-Identifier: LGPL-3.0-or-later

//! CASA sdintimaging's mapping to the shared cube and Taylor imager.

use super::{ImagingRequest, Map, TcleanRefusal, Value, defaults, json};

impl ImagingRequest {
    /// Resolve the interferometer branch of CASA's sdintimaging task.
    ///
    /// # Errors
    /// Refuses unsupported combinations and invalid shared imager controls.
    pub fn from_sdintimaging(values: &Map<String, Value>) -> Result<Self, TcleanRefusal> {
        let mut params = values.clone();
        for name in ["usedata", "gridder", "specmode", "deconvolver", "nchan"] {
            if !params.contains_key(name) {
                return Err(TcleanRefusal::new(
                    name,
                    format!("missing sdintimaging parameter {name}"),
                ));
            }
        }
        if !matches!(params["usedata"].as_str(), Some("int" | "sd" | "sdint")) {
            return Err(TcleanRefusal::not_yet("usedata", &params["usedata"], 2750));
        }
        for key in ["usedata", "sdpsf", "sdimage", "sdgain", "dishdia"] {
            params.remove(key);
        }
        params.insert("conjbeams".into(), json!(false));
        params.insert("normtype".into(), json!("flatnoise"));
        if params["gridder"] != "mosaic" {
            params.insert("mosweight".into(), json!(false));
        }
        let multiterm = match params["specmode"].as_str() {
            Some("mfs") if params["deconvolver"] == "mtmfs" => true,
            Some("cube") => false,
            _ => {
                return Err(TcleanRefusal::not_yet(
                    "specmode",
                    &params["specmode"],
                    2750,
                ));
            }
        };
        if multiterm {
            if params["nchan"].as_i64().unwrap_or_default() < 1 {
                return Err(TcleanRefusal::not_yet(
                    "nchan",
                    "automatic SDINT Taylor grid",
                    2750,
                ));
            }
            params.insert("specmode".into(), json!("mvc"));
        }
        let mut request =
            Self::from_imager_values(&defaults::merge_tclean_defaults(&params), multiterm)?;
        if values["usedata"] != "int" {
            let path = |key: &str| {
                values
                    .get(key)
                    .and_then(Value::as_str)
                    .filter(|v| !v.is_empty())
                    .map(std::path::PathBuf::from)
            };
            let number = |key: &str| {
                values
                    .get(key)
                    .and_then(Value::as_f64)
                    .filter(|n| *n > 0.0)
                    .map(|n| n as f32)
                    .ok_or_else(|| TcleanRefusal::new(key, format!("positive {key} required")))
            };
            request.single_dish = Some(crate::joint::Inputs {
                image: path("sdimage").ok_or_else(|| {
                    TcleanRefusal::new("sdimage", "missing single-dish image".to_string())
                })?,
                psf: path("sdpsf"),
                joint: values["usedata"] == "sdint",
                gain: number("sdgain")?,
                diameter: number("dishdia")?,
            });
        }
        request.imagename.as_mut_os_string().push(if multiterm {
            ".joint.multiterm"
        } else {
            ".joint.cube"
        });
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::request::tests::resolved;
    #[test]
    fn sdint_explicit_grid_is_separate_from_mvc_defaults() {
        let mut params=resolved(json!({"specmode":"mfs","deconvolver":"mtmfs","nterms":2,"nchan":5,"start":"1GHz","width":"200MHz","usedata":"int"})).unwrap();
        let req = ImagingRequest::from_sdintimaging(&params).unwrap();
        assert!(req.explicit_mvc_grid);
        assert_eq!(req.start.as_deref(), Some("1GHz"));
        assert_eq!(req.width.as_deref(), Some("200MHz"));
        assert_eq!(req.mvc_output_channels.unwrap().get(), 5);
        assert_eq!(
            req.imagename.file_name().unwrap().to_str(),
            Some("unused.joint.multiterm")
        );
        params.insert("specmode".into(), json!("mvc"));
        let ordinary = ImagingRequest::from_tclean(&params).unwrap();
        assert!(!ordinary.explicit_mvc_grid);
        assert!(ordinary.start.is_none() && ordinary.width.is_none());
    }

    #[test]
    fn sdint_requires_an_image_for_both_single_dish_modes() {
        assert!(ImagingRequest::from_sdintimaging(&Map::new()).is_err());
        for mode in ["sd", "sdint"] {
            let params = resolved(
                json!({"usedata":mode,"specmode":"cube","nchan":3,"deconvolver":"multiscale"}),
            )
            .unwrap();
            assert_eq!(
                ImagingRequest::from_sdintimaging(&params)
                    .unwrap_err()
                    .parameter,
                "sdimage"
            );
        }
    }
}
