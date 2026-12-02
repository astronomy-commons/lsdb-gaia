"""Gaia DR4 bulk-download regions.

A region id is a nested HEALPix pixel written digit by digit: the first character is
the base pixel in hex (``0``-``B``), each following character (``0``-``3``) adds one
order. So ``B332`` is order 3 and ``000`` is order 2.
"""

from hats.pixel_math.healpix_pixel import HealpixPixel


def healpix_to_region_id(pixel: HealpixPixel) -> str:
    """Region id of a HEALPix pixel, e.g. ``HealpixPixel(3, 766)`` -> ``"B332"``."""
    npix = pixel.pixel
    digits = []
    for power in range(pixel.order, -1, -1):
        factor = 4**power
        digits.append(format(npix // factor, "X"))
        npix %= factor
    return "".join(digits)


def region_id_to_healpix(region_id: str) -> HealpixPixel:
    """HEALPix pixel of a region id, e.g. ``"B332"`` -> ``HealpixPixel(3, 766)``."""
    npix = 0
    for char in region_id:
        npix = npix * 4 + int(char, base=16)
    return HealpixPixel(len(region_id) - 1, npix)


def overlaps(a: HealpixPixel, b: HealpixPixel) -> bool:
    """Whether one pixel contains the other (or they are equal)."""
    low, high = (a, b) if a.order <= b.order else (b, a)
    return high.pixel >> (2 * (high.order - low.order)) == low.pixel
