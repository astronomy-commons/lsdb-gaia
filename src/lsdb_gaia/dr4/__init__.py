"""Gaia DR4 bulk-download tables with LSDB."""

from lsdb_gaia.dr4.catalog import open_gaia_dr4
from lsdb_gaia.dr4.storage import ESA_DR4_S3_ENDPOINT, GAIA_DR4
from lsdb_gaia.dr4.tables import NESTED_TABLES, TABLE_PATHS

__all__ = ["ESA_DR4_S3_ENDPOINT", "GAIA_DR4", "NESTED_TABLES", "TABLE_PATHS", "open_gaia_dr4"]
