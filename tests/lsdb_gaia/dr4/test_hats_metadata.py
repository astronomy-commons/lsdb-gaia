import zipfile

import hats

import lsdb_gaia.dr4.hats_metadata as hats_metadata
import lsdb_gaia.dr4.parquet_metadata as parquet_metadata
from lsdb_gaia.dr4.hats_metadata import gaia_source_hats_dir


def test_packaged_gaia_source_hats():
    """The packaged gaia_source HATS metadata is readable by hats and covers the whole sky."""
    catalog = hats.read_hats(gaia_source_hats_dir())
    assert catalog.catalog_info.healpix_column == "healpix29"
    assert catalog.catalog_info.npix_suffix == "/"
    pixels = catalog.get_healpix_pixels()
    assert len(pixels) == 1788
    assert sum(4.0**-pixel.order for pixel in pixels) == 12
    assert {"source_id", "ra", "dec", "healpix29"} <= set(catalog.schema.names)


def test_zipped_resource_is_copied_to_cache(monkeypatch, tmp_path):
    """A resource that is not on the filesystem is copied once to the cache directory."""
    package_dir = gaia_source_hats_dir()
    zip_path = tmp_path / "package.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        for file in package_dir.rglob("*"):
            if file.is_file():
                zf.write(file, f"pkg/gaia_source_hats/{file.relative_to(package_dir)}")

    cache = tmp_path / "cache"
    monkeypatch.setattr(parquet_metadata, "CACHE_DIR", cache)
    monkeypatch.setattr(hats_metadata, "files", lambda package: zipfile.Path(zip_path, "pkg/"))

    hats_dir = gaia_source_hats_dir()
    assert hats_dir == cache / "gaia_source_hats"
    assert len(hats.read_hats(hats_dir).get_healpix_pixels()) == 1788
    assert gaia_source_hats_dir() == hats_dir
    assert [p.name for p in cache.iterdir()] == ["gaia_source_hats"]
