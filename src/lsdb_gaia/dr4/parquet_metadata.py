"""Parquet metadata of Gaia DR4 tables: published data file lists and schemas.

Both are static, so they are fetched from the bucket on first use and cached in
`cache_dir` as ``data_file_sizes/<table>.txt`` and ``common_metadata/<table>.parquet``.
"""

import os
import tempfile
from collections.abc import Callable
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from hats.io.file_io import write_parquet_metadata
from hats.pixel_math.healpix_pixel import HealpixPixel

from lsdb_gaia.dr4.regions import region_id_to_healpix
from lsdb_gaia.dr4.tables import check_table, table_dir

CACHE_DIR: str | Path | None = None
"""Cache directory override, e.g. ``lsdb_gaia.dr4.parquet_metadata.CACHE_DIR = "/scratch/lsdb_gaia"``."""


def cache_dir() -> Path:
    """Directory for cached metadata.

    The first of: `CACHE_DIR`, the ``LSDB_GAIA_CACHE_DIR`` environment variable,
    ``$XDG_CACHE_HOME/lsdb_gaia/dr4``, ``~/.cache/lsdb_gaia/dr4``.
    """
    if CACHE_DIR is not None:
        return Path(CACHE_DIR)
    if env_dir := os.environ.get("LSDB_GAIA_CACHE_DIR"):
        return Path(env_dir)
    base = os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache"
    return Path(base) / "lsdb_gaia" / "dr4"


def _write_cache_file(path: Path, write: Callable[[str], None]) -> None:
    """Write a cache file via ``write(tmp_path)``; it appears at ``path`` only once complete."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent, prefix=f".{path.name}.") as tmp_dir:
        tmp_path = Path(tmp_dir) / path.name
        write(str(tmp_path))
        os.replace(tmp_path, path)


def list_data_files(table: str) -> list[str]:
    """Data file paths of a table relative to its directory, from its published file list.

    The list (``_data_file_sizes.txt``) is fetched from the bucket on first use and cached in `cache_dir`.
    """
    check_table(table)
    path = cache_dir() / "data_file_sizes" / f"{table}.txt"
    if not path.exists():
        text = (table_dir(table) / "_data_file_sizes.txt").read_text()
        _write_cache_file(path, lambda tmp_path: Path(tmp_path).write_text(text))
    lines = path.read_text().splitlines()
    return [line.split("\t")[0].removeprefix("./") for line in lines if line.strip()]


def files_by_region(table: str) -> dict[HealpixPixel, list[str]]:
    """Map each region of a table to the bucket paths of its data files."""
    groups = {}
    for file in list_data_files(table):
        region_id = file.split("region=", 1)[1].split("/", 1)[0]
        groups.setdefault(region_id_to_healpix(region_id), []).append((table_dir(table) / file).path)
    return groups


def fetch_schema(table: str) -> pa.Schema:
    """Arrow schema of a table, read from the footer of its first data file in the bucket."""
    with (table_dir(table) / list_data_files(table)[0]).open("rb") as f:
        return pq.read_schema(f)


def read_schema(table: str) -> pa.Schema:
    """Arrow schema of a table, fetched from the bucket on first use and cached in `cache_dir`."""
    check_table(table)
    path = cache_dir() / "common_metadata" / f"{table}.parquet"
    if not path.exists():
        schema = fetch_schema(table)
        _write_cache_file(path, lambda tmp_path: write_parquet_metadata(schema, tmp_path))
    return pq.read_schema(path)
