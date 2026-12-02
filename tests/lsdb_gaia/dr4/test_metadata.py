import hats

from lsdb_gaia.dr4.metadata import gaia_source_hats_dir


def test_packaged_gaia_source_hats():
    """The packaged gaia_source HATS metadata is readable by hats and covers the whole sky."""
    catalog = hats.read_hats(gaia_source_hats_dir())
    assert catalog.catalog_info.healpix_column == "healpix29"
    assert catalog.catalog_info.npix_suffix == "/"
    pixels = catalog.get_healpix_pixels()
    assert len(pixels) == 1788
    assert sum(4.0**-pixel.order for pixel in pixels) == 12
    assert {"source_id", "ra", "dec", "healpix29"} <= set(catalog.schema.names)
