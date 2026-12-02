import pytest
from hats.pixel_math.healpix_pixel import HealpixPixel

from lsdb_gaia.dr4.regions import healpix_to_region_id, overlaps, region_id_to_healpix


@pytest.mark.parametrize(
    ("region_id", "pixel"),
    [
        ("000", HealpixPixel(2, 0)),
        ("0010", HealpixPixel(3, 4)),
        ("B332", HealpixPixel(3, 11 * 64 + 3 * 16 + 3 * 4 + 2)),
        ("7002113", HealpixPixel(6, 7 * 4**6 + 2 * 4**3 + 1 * 4**2 + 1 * 4 + 3)),
    ],
)
def test_region_id_round_trip(region_id, pixel):
    """Region ids map to nested HEALPix pixels and back, with an uppercase hex base pixel."""
    assert region_id_to_healpix(region_id) == pixel
    assert healpix_to_region_id(pixel) == region_id


def test_overlaps():
    """A pixel overlaps itself, its ancestors and descendants, but not its siblings."""
    parent = HealpixPixel(3, 5)
    child = HealpixPixel(4, 5 * 4 + 2)
    sibling = HealpixPixel(3, 6)
    assert overlaps(parent, parent)
    assert overlaps(parent, child)
    assert overlaps(child, parent)
    assert not overlaps(sibling, child)
