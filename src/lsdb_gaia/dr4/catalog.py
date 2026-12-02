"""Open Gaia DR4 tables as a single LSDB catalog."""

import lsdb

from lsdb_gaia.dr4.hats_metadata import gaia_source_hats_dir
from lsdb_gaia.dr4.join import empty_frame, join, join_partition
from lsdb_gaia.dr4.parquet_metadata import files_by_region
from lsdb_gaia.dr4.regions import healpix_to_region_id
from lsdb_gaia.dr4.tables import GAIA_SOURCE, check_table, table_dir


def _gaia_source_path(catalog_base_dir, pixel, query_params=None, npix_suffix="/"):
    region_id = healpix_to_region_id(pixel)
    return table_dir(GAIA_SOURCE) / "data" / f"region={region_id}" / "sector_001"


def _with_source_id(columns):
    return ["source_id", *(c for c in columns if c != "source_id")]


def open_gaia_dr4(tables, search_filter=None):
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

    Returns
    -------
    lsdb.Catalog
        Lazy catalog with one row per source, indexed by gaia_source ``healpix29``.

    Notes
    -----
    DR4 files are partitioned by ``source_id``, while ``healpix29`` is computed from
    the coordinates. For a small fraction of sources (~0.002% in tested regions) the
    two disagree, so such a source sits in a partition whose pixel does not contain
    its position. A spatial filter can miss these sources when it covers their
    position but not the partition they are stored in.
    """
    tables = dict(tables)
    for table in tables:
        check_table(table)
    gaia_source = lsdb.open_catalog(
        gaia_source_hats_dir(),
        search_filter=search_filter,
        columns=_with_source_id(tables.pop(GAIA_SOURCE, [])),
        path_generator=_gaia_source_path,
    )
    if not tables:
        return gaia_source

    joined_tables = {}
    meta = gaia_source.meta
    for table, columns in tables.items():
        columns = _with_source_id(columns)
        empty_df = empty_frame(table, columns)
        joined_tables[table] = (files_by_region(table), columns, empty_df)
        meta = join(meta, table, empty_df)
    return gaia_source.map_partitions(join_partition, tables=joined_tables, include_pixel=True, meta=meta)
