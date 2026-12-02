"""Open Gaia DR4 bulk-download tables from the ESA CDN as a single LSDB catalog.

The tables in `TABLE_PATHS` are all laid out as `data/region=<id>/sector_NNN/*.parquet`,
with sources assigned to regions by `source_id`. gaia_source provides the positions; other
tables are inner-joined to it on `source_id`, as flat columns for tables with one row per
source, and as nested columns for tables in `NESTED_TABLES`.

NB: This was copied directly from Kostya's gist, and **should** be more thoroughly vetted:
https://gist.github.com/hombit/02cc3b580236a239efbe70b7e1380b3d 
"""

import difflib
import os
from pathlib import Path

import hats.io.paths as paths
import lsdb
import nested_pandas as npd
import pandas as pd
import pyarrow.parquet as pq
from hats.catalog import PartitionInfo
from hats.catalog.dataset.table_properties import TableProperties
from hats.io.file_io import write_parquet_metadata
from hats.pixel_math.healpix_pixel import HealpixPixel
from upath import UPath

ESA_DR4_S3_ENDPOINT = "https://eu-1.cdn77-storage.com"

GAIA_DR4 = UPath(
    "s3://gaia-dr4/Gaia/gdr4",
    anon=True,
    endpoint_url=ESA_DR4_S3_ENDPOINT,
    default_block_size=128 * 1024,
)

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
    "nss_resolved_pair",
    "nss_two_body_orbit",
    "optical_pair",
    "rvs_epoch_parameters_double",
    "rvs_epoch_parameters_single",
    "rvs_transit_description",
    "vari_classifier_result",
    "vari_epoch_flags",
    "xp_epoch_crowding_golden_sample",
    "xp_epoch_spectrum_golden_sample",
}

_GAIA_SOURCE = "gaia_source"


def _default_hats_dir():
    cache = os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache"
    return Path(cache) / "lsdb_gaia" / "gaia_source_hats"


def _healpix_to_region_id(order, npix):
    digits = []
    for power in range(order, -1, -1):
        factor = 4**power
        digits.append(format(npix // factor, "X"))
        npix %= factor
    return "".join(digits)


def _region_id_to_healpix(region_id):
    npix = 0
    for char in region_id:
        npix = npix * 4 + int(char, base=16)
    return HealpixPixel(len(region_id) - 1, npix)


def _check_table(table):
    if table in TABLE_PATHS:
        return
    message = f"Unknown or unsupported Gaia DR4 table {table!r}."
    close = difflib.get_close_matches(table, TABLE_PATHS, n=3)
    if close:
        message += f" Did you mean: {', '.join(close)}?"
    message += " Supported tables: sorted(lsdb_gaia.TABLE_PATHS)."
    raise ValueError(message)


def _table_dir(table):
    _check_table(table)
    return GAIA_DR4 / TABLE_PATHS[table]


def _gaia_source_path(catalog_base_dir, pixel, query_params=None, npix_suffix="/"):
    region_id = _healpix_to_region_id(pixel.order, pixel.pixel)
    return _table_dir(_GAIA_SOURCE) / "data" / f"region={region_id}" / "sector_001"


def _list_data_files(table):
    text = (_table_dir(table) / "_data_file_sizes.txt").read_text()
    return [line.split("\t")[0].removeprefix("./") for line in text.splitlines() if line.strip()]


def _files_by_region(table):
    """{region pixel: [file paths]} from the table's published file list."""
    groups = {}
    for file in _list_data_files(table):
        region_id = file.split("region=", 1)[1].split("/", 1)[0]
        groups.setdefault(_region_id_to_healpix(region_id), []).append((_table_dir(table) / file).path)
    return groups


def _read_schema(table):
    with (_table_dir(table) / _list_data_files(table)[0]).open("rb") as f:
        return pq.read_schema(f)


def _write_gaia_source_hats(hats_dir):
    """Write the HATS metadata LSDB needs for gaia_source, skipping files that already exist."""
    hats_dir = UPath(hats_dir)
    hats_dir.mkdir(parents=True, exist_ok=True)
    if not (hats_dir / "hats.properties").exists():
        TableProperties(
            catalog_name="gaia_dr4",
            catalog_type="object",
            ra_column="ra",
            dec_column="dec",
            healpix_column="healpix29",
            healpix_order=29,
            npix_suffix="/",
        ).to_properties_file(hats_dir)
    if not (hats_dir / "partition_info.csv").exists():
        PartitionInfo(list(_files_by_region(_GAIA_SOURCE))).write_to_file(hats_dir / "partition_info.csv")
    common_metadata = paths.get_common_metadata_pointer(hats_dir)
    if not common_metadata.exists():
        common_metadata.parent.mkdir(exist_ok=True)
        write_parquet_metadata(_read_schema(_GAIA_SOURCE), common_metadata)


def _with_source_id(columns):
    return ["source_id", *(c for c in columns if c != "source_id")]


def _overlaps(a, b):
    low, high = (a, b) if a.order <= b.order else (b, a)
    return high.pixel >> (2 * (high.order - low.order)) == low.pixel


def _overlapping_files(region_files, pixel):
    return [file for region, files in region_files.items() if _overlaps(region, pixel) for file in files]


def _empty_frame(table, columns):
    empty = _read_schema(table).empty_table().select(columns)
    return npd.NestedFrame(empty.to_pandas(types_mapper=pd.ArrowDtype))


def _join(df, table, table_df):
    index_name = df.index.name
    if table in NESTED_TABLES:
        nested = table_df.set_index("source_id")
        joined = df.reset_index().set_index("source_id").join_nested(nested, table, how="inner")
        return joined.reset_index().set_index(index_name)
    joined = df.reset_index().merge(table_df, on="source_id", how="inner", suffixes=("", f"_{table}"))
    return joined.set_index(index_name)


def _join_partition(gaia_df, pixel, tables):
    df = gaia_df
    for table, (region_files, columns, empty_df) in tables.items():
        files = _overlapping_files(region_files, pixel)
        table_df = npd.read_parquet(files, columns=columns, filesystem=GAIA_DR4.fs) if files else empty_df
        df = _join(df, table, table_df)
    return df


def open_gaia_dr4(tables, search_filter=None, hats_dir=None):
    """Open Gaia DR4 tables as one LSDB catalog, joined on ``source_id``.

    Data are read lazily from the ESA Gaia DR4 bulk-download bucket. gaia_source
    provides positions and partitioning; every other table is inner-joined to it,
    so only sources present in all requested tables are kept. Tables with one row
    per source become flat columns (clashing names get a ``_<table>`` suffix);
    tables in `NESTED_TABLES` become a nested column named after the table.

    Parameters
    ----------
    tables : dict of str to list of str
        Gaia archive table names mapped to the columns to load, e.g.
        ``{"gaia_source": ["phot_g_mean_mag"], "rvs_epoch_parameters_single": ["radial_velocity"]}``.
        Supported tables are the keys of `TABLE_PATHS`. ``source_id`` is always
        loaded; gaia_source ``ra``, ``dec`` and ``healpix29`` are always loaded too.
    search_filter : lsdb.core.search.AbstractSearch, optional
        Spatial filter applied to gaia_source, e.g. ``lsdb.ConeSearch``.
        By default the whole sky is used.
    hats_dir : str or path-like, optional
        Directory for the gaia_source HATS metadata, written on first use and reused
        afterwards. Defaults to ``$XDG_CACHE_HOME/lsdb_gaia/gaia_source_hats``
        (``~/.cache/...`` when the variable is unset).

    Returns
    -------
    lsdb.Catalog
        Lazy catalog with one row per source, indexed by gaia_source ``healpix29``.
    """
    tables = dict(tables)
    for table in tables:
        _check_table(table)
    gaia_source_columns = _with_source_id(tables.pop(_GAIA_SOURCE, []))
    hats_dir = _default_hats_dir() if hats_dir is None else hats_dir
    _write_gaia_source_hats(hats_dir)
    gaia_source = lsdb.open_catalog(
        hats_dir,
        search_filter=search_filter,
        columns=gaia_source_columns,
        path_generator=_gaia_source_path,
    )
    if not tables:
        return gaia_source

    joined_tables = {}
    meta = gaia_source.meta
    for table, columns in tables.items():
        columns = _with_source_id(columns)
        empty_df = _empty_frame(table, columns)
        joined_tables[table] = (_files_by_region(table), columns, empty_df)
        meta = _join(meta, table, empty_df)
    return gaia_source.map_partitions(_join_partition, tables=joined_tables, include_pixel=True, meta=meta)