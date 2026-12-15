// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_images::PagedImage;

use crate::TaskInvocation;

/// CASA returns None before setting up either imager on these input errors.
pub(super) fn input_warning(task: &TaskInvocation<'_>) -> Option<String> {
    let params = task.plain_values();
    if params["usedata"] == "int" {
        return None;
    }
    let open = |key: &str| {
        let path = task.io_path(params[key].as_str().unwrap_or_default());
        PagedImage::<f32>::open(&path)
    };
    let Ok(image) = open("sdimage") else {
        return Some("cannot open sdimage".into());
    };
    if image.axis_names().get(3).map(String::as_str) != Some("Frequency") {
        return Some("sdimage must have Frequency on pixel axis 3".into());
    }
    if params["usedata"] == "sdint" && params["stokes"] != "I" {
        return Some("joint imaging supports only Stokes I".into());
    }
    if params["sdpsf"] != "" && open("sdpsf").is_err() {
        return Some("cannot open sdpsf".into());
    }
    for name in ["sdgain", "dishdia"] {
        if !params[name]
            .as_f64()
            .is_some_and(|x| x.is_finite() && x > 0.0)
        {
            return Some(format!("{name} must be finite and positive"));
        }
    }
    None
}
