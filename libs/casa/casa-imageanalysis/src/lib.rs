// SPDX-License-Identifier: LGPL-3.0-or-later
#![doc = include_str!("../README.md")]
#![warn(missing_docs)]
pub mod analysis;
mod component_list_image;
pub mod convolve2d;
#[cfg(feature = "immath-test-hooks")]
#[doc(hidden)]
pub mod immath_test_hooks;
#[cfg(feature = "immoments-test-hooks")]
#[doc(hidden)]
pub mod immoments_test_hooks;
#[cfg(feature = "imregrid-test-hooks")]
#[doc(hidden)]
pub mod imregrid_test_hooks;
#[cfg(feature = "imstat-test-hooks")]
pub mod imstat_test_hooks;
pub mod linear_mosaic;
pub mod masks;
pub mod metadata;
mod plane;
pub mod polarization;
pub mod regions;
pub mod regrid;
#[cfg(feature = "selected-image-test-hooks")]
#[doc(hidden)]
pub mod selected_image_test_hooks;
pub mod spatial;
pub mod spectral;
pub mod tool;
pub use analysis::{
    ExportFitsRequest, FeatherOptions, FeatherRequest, FeatherSummary, FitsExportSummary,
    FitsImportSummary, ImageHeaderSummary, ImageMathSummary, ImageRegridSummary,
    ImageStatisticsSummary, ImageSubimageSummary, ImheadValue, ImmathRequest, ImmomentsRequest,
    ImpbcorRequest, ImportFitsRequest, ImportFitsValue, ImpvRequest, ImregridRequest,
    ImstatOutcome, ImstatPlanesSummary, ImstatRequest, ImsubimageRequest, MomentAxis,
    MomentImageSummary, MomentMapSummary, PbcorBeam, PbcorRegion, PbcorSummary, PvAmount,
    PvImageSummary, PvPosition, export_fits, exportfits, feather, feather_plane,
    feather_with_cancellation, imhead, imhead_add_delete, imhead_extrema, imhead_put, immath,
    immath_with_cancellation, immoments, immoments_with_cancellation, impbcor,
    impbcor_with_cancellation, import_fits, importfits, impv, impv_with_cancellation, imregrid,
    imregrid_with_cancellation, imstat, imstat_with_cancellation, imsubimage,
    imsubimage_with_cancellation, parse_image_channel_selection, parse_imstat_algorithm,
};
pub use analysis::{ImregridOutcome, ImregridTemplate};
pub use component_list_image::ComponentListImage;
pub use convolve2d::{Convolved, convolve2d};
pub use linear_mosaic::{
    DefinedOutputGrid, ImageWeightType, LinearMosaicTool, LinearMosaicType, WeightType,
    linearmosaic,
};
pub use masks::{MakemaskFreqs, MakemaskMode, MakemaskRequest, MakemaskSummary, makemask};
pub use metadata::{
    ImageMetaDataTool, ImhistoryMode, ImhistoryOutcome, ImhistoryRequest, MetaDataListOutcome,
    imhistory,
};
pub use polarization::{
    FourierRmOptions, ImagePolTool, RmfitRequest, RmfitSummary, RotationMeasureOptions, rmfit,
};
pub use regions::{BcsRegion, FromBcsOptions, RegionManager, from_bcs, selected_channels};
pub use regrid::{
    RegridTemplate, Regridded, check_regrid, check_regrid_along_frequency, regrid,
    regrid_along_frequency,
};
