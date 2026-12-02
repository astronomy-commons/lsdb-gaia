"""HATS metadata of gaia_source.

The gaia_source HATS metadata LSDB needs (``hats.properties``, ``partition_info.csv`` and
``dataset/_common_metadata``) is static, so it ships with the package as a resource.
`_write_gaia_source_hats` regenerates it from the bucket.
"""

import shutil
import tempfile
from importlib.resources import files
from importlib.resources.abc import Traversable
from pathlib import Path

import hats.io.paths as paths
from hats.catalog import PartitionInfo
from hats.catalog.dataset.table_properties import TableProperties
from hats.io.file_io import write_parquet_metadata

from lsdb_gaia.dr4.parquet_metadata import cache_dir, fetch_schema, files_by_region
from lsdb_gaia.dr4.tables import GAIA_SOURCE

_GAIA_SOURCE_HATS_RESOURCE = "gaia_source_hats"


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
    write_parquet_metadata(fetch_schema(GAIA_SOURCE), common_metadata)


def _copy_tree(src: Traversable, dst: Path) -> None:
    dst.mkdir(parents=True, exist_ok=True)
    for item in src.iterdir():
        if item.is_dir():
            _copy_tree(item, dst / item.name)
        else:
            (dst / item.name).write_bytes(item.read_bytes())


def _copy_to_cache(resource: Traversable) -> Path:
    """Copy the resource to the cache directory, unless it is already there."""
    target = cache_dir() / _GAIA_SOURCE_HATS_RESOURCE
    if target.exists():
        return target
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_dir = Path(tempfile.mkdtemp(dir=target.parent, prefix=f".{target.name}."))
    _copy_tree(resource, tmp_dir)
    try:
        tmp_dir.rename(target)
    except OSError:  # another process got there first
        shutil.rmtree(tmp_dir)
    return target


def gaia_source_hats_dir() -> Path:
    """Local directory with the packaged gaia_source HATS metadata.

    The package directory is used directly when it is on the filesystem; otherwise
    (e.g. a zipped install) the resource is copied once to the cache directory,
    see `lsdb_gaia.dr4.parquet_metadata.cache_dir`.

    Returns
    -------
    pathlib.Path
        Directory to pass to `lsdb.open_catalog`.
    """
    resource = files(__package__) / _GAIA_SOURCE_HATS_RESOURCE
    if isinstance(resource, Path):
        return resource
    return _copy_to_cache(resource)
