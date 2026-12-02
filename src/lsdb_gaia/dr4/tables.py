"""Gaia DR4 tables available in the bulk-download bucket.

Only tables laid out as ``data/region=<id>/sector_NNN/*.parquet`` with a ``source_id``
column are listed: they are partitioned by ``source_id`` into the same regions as
gaia_source, so they can be joined to it partition by partition.
"""

import difflib

from upath import UPath

from lsdb_gaia.dr4.storage import GAIA_DR4

GAIA_SOURCE = "gaia_source"

# Gaia archive table name -> path in the bucket
TABLE_PATHS = {
    "all_source_astrometry": "All-source/AllSourceAstrometry",
    "all_source_flags": "All-source/AllSourceFlags",
    "all_source_match": "All-source/AllSourceMatch",
    "all_source_photometry": "All-source/AllSourcePhotometry",
    "all_source_rvs": "All-source/AllSourceRvs",
    "ap_chem": "Astrophysical_parameters/ApChem",
    "ap_class": "Astrophysical_parameters/ApClass",
    "ap_class_ir": "Astrophysical_parameters/ApClassIr",
    "ap_emission": "Astrophysical_parameters/ApEmission",
    "ap_hot": "Astrophysical_parameters/ApHot",
    "ap_rvs": "Astrophysical_parameters/ApRvs",
    "ap_rvs_epoch": "Astrophysical_parameters/ApRvsEpoch",
    "ap_xp": "Astrophysical_parameters/ApXp",
    "ap_xp_epoch": "Astrophysical_parameters/ApXpEpoch",
    "ap_xp_supp": "Astrophysical_parameters/ApXpSupp",
    "crowded_field_epoch_astrometry": "Crowded_fields/CrowdedFieldEpochAstrometry",
    "crowded_field_epoch_photometry": "Crowded_fields/CrowdedFieldEpochPhotometry",
    "crowded_field_source": "Crowded_fields/CrowdedFieldSource",
    "dr3_neighbourhood": "Cross_match/Dr3Neighbourhood",
    "epoch_astrometry_golden_sample": "Golden_sample/EpochAstrometryGoldenSample",
    "epoch_image_golden_sample": "Golden_sample/EpochImageGoldenSample",
    "epoch_photometry": "Photometry/EpochPhotometry",
    "epoch_photometry_ccd_golden_sample": "Golden_sample/EpochPhotometryCcdGoldenSample",
    "gaia_source": "GaiaSource",
    "gaia_source_environment": "Source_environment/GaiaSourceEnvironment",
    "gaia_source_with_rv": "GaiaSourceWithRv",
    "galaxy_candidates": "Extra-galactic/GalaxyCandidates",
    "galaxy_morphology_input_list": "Extra-galactic/GalaxyMorphologyInputList",
    "grav_lens_component": "Extra-galactic/GravLensComponent",
    "grav_lens_input_list": "Extra-galactic/GravLensInputList",
    "grav_lens_observation": "Extra-galactic/GravLensObservation",
    "grav_lens_redshift": "Extra-galactic/GravLensRedshift",
    "grav_lens_xp_mean_spectrum": "Extra-galactic/GravLensXpMeanSpectrum",
    "mcmc_samples_gsp_phot": "Astrophysical_parameters/McmcSamplesGspPhot",
    "nss_acceleration_astro": "Non-single_stars/NssAccelerationAstro",
    "nss_acceleration_astro_supp": "Non-single_stars/NssAccelerationAstroSupp",
    "nss_epoch_flags": "Non-single_stars/NssEpochFlags",
    "nss_masses": "Non-single_stars/NssMasses",
    "nss_masses_supp": "Non-single_stars/NssMassesSupp",
    "nss_multiple_orbits": "Non-single_stars/NssMultipleOrbits",
    "nss_multiple_orbits_supp": "Non-single_stars/NssMultipleOrbitsSupp",
    "nss_multiplicity": "Non-single_stars/NssMultiplicity",
    "nss_non_linear_spectro": "Non-single_stars/NssNonLinearSpectro",
    "nss_resolved_pair": "Non-single_stars/NssResolvedPair",
    "nss_resolved_pair_supp": "Non-single_stars/NssResolvedPairSupp",
    "nss_two_body_orbit": "Non-single_stars/NssTwoBodyOrbit",
    "nss_two_body_orbit_supp": "Non-single_stars/NssTwoBodyOrbitSupp",
    "nss_vim_fl": "Non-single_stars/NssVimFl",
    "optical_pair": "Non-single_stars/OpticalPair",
    "qso_candidates": "Extra-galactic/QsoCandidates",
    "qso_morphology_input_list": "Extra-galactic/QsoMorphologyInputList",
    "residual_image": "Source_environment/ResidualImage",
    "rvs_epoch_parameters_double": "Spectroscopy/RvsEpochParametersDouble",
    "rvs_epoch_parameters_single": "Spectroscopy/RvsEpochParametersSingle",
    "rvs_mean_spectrum": "Spectroscopy/RvsMeanSpectrum",
    "rvs_transit_description": "Spectroscopy/RvsTransitDescription",
    "rvs_two_body_orbit": "Spectroscopy/RvsTwoBodyOrbit",
    "spurious_signal": "SpuriousSignal",
    "synthetic_photometry_gspc": "Photometry/SyntheticPhotometryGspc",
    "vari_agn": "Variability/VariAgn",
    "vari_cepheid": "Variability/VariCepheid",
    "vari_classifier_feature": "Variability/VariClassifierFeature",
    "vari_classifier_result": "Variability/VariClassifierResult",
    "vari_compact_companion": "Variability/VariCompactCompanion",
    "vari_eclipsing_binary": "Variability/VariEclipsingBinary",
    "vari_epoch_flags": "Variability/VariEpochFlags",
    "vari_flaring_star": "Variability/VariFlaringStar",
    "vari_gvd_classifier_feature": "Variability/VariGvdClassifierFeature",
    "vari_long_period_variable": "Variability/VariLongPeriodVariable",
    "vari_microlensing": "Variability/VariMicrolensing",
    "vari_planetary_transit": "Variability/VariPlanetaryTransit",
    "vari_pms_oscillator": "Variability/VariPmsOscillator",
    "vari_rad_vel_statistics": "Variability/VariRadVelStatistics",
    "vari_rotation_modulation": "Variability/VariRotationModulation",
    "vari_rrlyrae": "Variability/VariRrlyrae",
    "vari_short_timescale": "Variability/VariShortTimescale",
    "vari_summary": "Variability/VariSummary",
    "vari_unsupervised": "Variability/VariUnsupervised",
    "vari_yso": "Variability/VariYso",
    "xp_continuous_mean_spectrum": "Spectroscopy/XpContinuousMeanSpectrum",
    "xp_epoch_crowding_golden_sample": "Golden_sample/XpEpochCrowdingGoldenSample",
    "xp_epoch_spectrum_golden_sample": "Golden_sample/XpEpochSpectrumGoldenSample",
    "xp_summary": "Spectroscopy/XpSummary",
}

# Tables with several rows per source_id, joined as nested columns
NESTED_TABLES = {
    "all_source_match",
    "ap_rvs_epoch",
    "ap_xp_epoch",
    "crowded_field_epoch_astrometry",
    "crowded_field_epoch_photometry",
    "dr3_neighbourhood",
    "epoch_astrometry_golden_sample",
    "epoch_image_golden_sample",
    "epoch_photometry",
    "epoch_photometry_ccd_golden_sample",
    "grav_lens_observation",
    "nss_epoch_flags",
    "nss_masses",
    "nss_masses_supp",
    "nss_multiple_orbits",
    "nss_resolved_pair",
    "nss_resolved_pair_supp",
    "nss_two_body_orbit",
    "nss_two_body_orbit_supp",
    "optical_pair",
    "rvs_epoch_parameters_double",
    "rvs_epoch_parameters_single",
    "rvs_transit_description",
    "vari_classifier_result",
    "vari_epoch_flags",
    "xp_epoch_crowding_golden_sample",
    "xp_epoch_spectrum_golden_sample",
}


def check_table(table: str) -> None:
    """Raise ValueError for a table name missing from `TABLE_PATHS`, suggesting close names."""
    if table in TABLE_PATHS:
        return
    message = f"Unknown or unsupported Gaia DR4 table {table!r}."
    close = difflib.get_close_matches(table, TABLE_PATHS, n=3)
    if close:
        message += f" Did you mean: {', '.join(close)}?"
    message += " Supported tables: sorted(lsdb_gaia.dr4.TABLE_PATHS)."
    raise ValueError(message)


def table_dir(table: str) -> UPath:
    """Remote directory of a table."""
    check_table(table)
    return GAIA_DR4 / TABLE_PATHS[table]
