"""Partition-wise joins of Gaia DR4 tables to gaia_source on ``source_id``."""

import nested_pandas as npd
import pandas as pd
from hats.pixel_math.healpix_pixel import HealpixPixel

from lsdb_gaia.dr4.parquet_metadata import read_schema
from lsdb_gaia.dr4.regions import overlaps
from lsdb_gaia.dr4.storage import GAIA_DR4
from lsdb_gaia.dr4.tables import NESTED_TABLES


def overlapping_files(region_files: dict[HealpixPixel, list[str]], pixel: HealpixPixel) -> list[str]:
    """Data files of the regions overlapping a pixel."""
    return [file for region, files in region_files.items() if overlaps(region, pixel) for file in files]


def empty_frame(table: str, columns: list[str]) -> npd.NestedFrame:
    """Empty frame with the table's column types."""
    empty = read_schema(table).empty_table().select(columns)
    return npd.NestedFrame(empty.to_pandas(types_mapper=pd.ArrowDtype))


def join(df: npd.NestedFrame, table: str, table_df: npd.NestedFrame) -> npd.NestedFrame:
    """Inner-join a table to ``df`` on ``source_id``: nested for `NESTED_TABLES`, flat otherwise."""
    index_name = df.index.name
    if table in NESTED_TABLES:
        nested = table_df.set_index("source_id")
        joined = df.reset_index().set_index("source_id").join_nested(nested, table, how="inner")
        return joined.reset_index().set_index(index_name)
    joined = df.reset_index().merge(table_df, on="source_id", how="inner", suffixes=("", f"_{table}"))
    return joined.set_index(index_name)


def join_partition(
    gaia_df: npd.NestedFrame,
    pixel: HealpixPixel,
    tables: dict[str, tuple[dict[HealpixPixel, list[str]], list[str], npd.NestedFrame]],
) -> npd.NestedFrame:
    """Join every table to one gaia_source partition.

    ``tables`` maps a table name to its files by region, columns to load, and an
    empty frame used when no region of the table overlaps ``pixel``.
    """
    df = gaia_df
    for table, (region_files, columns, empty_df) in tables.items():
        files = overlapping_files(region_files, pixel)
        table_df = npd.read_parquet(files, columns=columns, filesystem=GAIA_DR4.fs) if files else empty_df
        df = join(df, table, table_df)
    return df
