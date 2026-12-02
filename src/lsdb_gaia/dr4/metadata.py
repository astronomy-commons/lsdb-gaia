"""Metadata of Gaia DR4 tables: published file lists, schemas, and gaia_source HATS metadata.

The gaia_source HATS metadata LSDB needs (``hats.properties``, ``partition_info.csv`` and
``dataset/_common_metadata``) is static, so it ships with the package as a resource.
`_write_gaia_source_hats` regenerates it from the bucket.
"""

import tempfile
from functools import cache
from importlib.resources import files
from importlib.resources.abc import Traversable
from pathlib import Path

import hats.io.paths as paths
import pyarrow as pa
import pyarrow.parquet as pq
from hats.catalog import PartitionInfo
from hats.catalog.dataset.table_properties import TableProperties
from hats.io.file_io import write_parquet_metadata
from hats.pixel_math.healpix_pixel import HealpixPixel

from lsdb_gaia.dr4.regions import region_id_to_healpix
from lsdb_gaia.dr4.tables import GAIA_SOURCE, table_dir

_GAIA_SOURCE_HATS_RESOURCE = "gaia_source_hats"


def list_data_files(table: str) -> list[str]:
    """Data file paths of a table relative to its directory, from its published file list."""
    text = (table_dir(table) / "_data_file_sizes.txt").read_text()
    return [line.split("\t")[0].removeprefix("./") for line in text.splitlines() if line.strip()]


def files_by_region(table: str) -> dict[HealpixPixel, list[str]]:
    """Map each region of a table to the bucket paths of its data files."""
    groups = {}
    for file in list_data_files(table):
        region_id = file.split("region=", 1)[1].split("/", 1)[0]
        groups.setdefault(region_id_to_healpix(region_id), []).append((table_dir(table) / file).path)
    return groups


def read_schema(table: str) -> pa.Schema:
    """Arrow schema of a table, read from the footer of its first data file."""
    with (table_dir(table) / list_data_files(table)[0]).open("rb") as f:
        return pq.read_schema(f)


def _write_gaia_source_hats(hats_dir: str | Path) -> None:
    """Write the gaia_source HATS metadata LSDB needs, reading the file list and schema from the bucket.

    Used to regenerate the packaged resource::

        _write_gaia_source_hats("src/lsdb_gaia/dr4/gaia_source_hats")
    """
    hats_dir = Path(hats_dir)
    hats_dir.mkdir(parents=True, exist_ok=True)
    TableProperties(
        catalog_name="gaia_dr4",
        catalog_type="object",
        ra_column="ra",
        dec_column="dec",
        healpix_column="healpix29",
        healpix_order=29,
        npix_suffix="/",
    ).to_properties_file(hats_dir)
    PartitionInfo(sorted(files_by_region(GAIA_SOURCE))).write_to_file(hats_dir / "partition_info.csv")
    common_metadata = paths.get_common_metadata_pointer(hats_dir)
    common_metadata.parent.mkdir(exist_ok=True)
    write_parquet_metadata(read_schema(GAIA_SOURCE), common_metadata)


def _copy_tree(src: Traversable, dst: Path) -> None:
    dst.mkdir(parents=True, exist_ok=True)
    for item in src.iterdir():
        if item.is_dir():
            _copy_tree(item, dst / item.name)
        else:
            (dst / item.name).write_bytes(item.read_bytes())


@cache
def gaia_source_hats_dir(parent_dir: str | Path | None = None) -> Path:
    """Local directory with the packaged gaia_source HATS metadata.

    The package directory is used directly when it is on the filesystem; otherwise
    (e.g. a zipped install) the resource is copied to a new temporary directory.

    Parameters
    ----------
    parent_dir : str or path-like, optional
        Where to create the temporary copy, if one is needed. Defaults to the
        system temporary directory.

    Returns
    -------
    pathlib.Path
        Directory to pass to `lsdb.open_catalog`.
    """
    resource = files(__package__) / _GAIA_SOURCE_HATS_RESOURCE
    if isinstance(resource, Path):
        return resource
    tmp_dir = Path(tempfile.mkdtemp(prefix="lsdb_gaia_", dir=parent_dir))
    _copy_tree(resource, tmp_dir)
    return tmp_dir
