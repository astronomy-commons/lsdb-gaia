import pytest

from lsdb_gaia.dr4 import NESTED_TABLES, TABLE_PATHS, open_gaia_dr4
from lsdb_gaia.dr4.tables import check_table


def test_nested_tables_are_known():
    """Every nested table is a supported table."""
    assert set(TABLE_PATHS) >= NESTED_TABLES


def test_check_table_accepts_known():
    """Known table names pass."""
    check_table("gaia_source")
    check_table("rvs_epoch_parameters_single")


def test_check_table_suggests_close_names():
    """A misspelled name gets close suggestions and a pointer to the full list."""
    with pytest.raises(ValueError, match="Did you mean: rvs_epoch_parameters_single") as excinfo:
        check_table("rvs_epoch_parameter_single")
    assert "sorted(lsdb_gaia.dr4.TABLE_PATHS)" in str(excinfo.value)


def test_check_table_without_suggestions():
    """A name with no close match still points to the full list."""
    with pytest.raises(ValueError, match="sorted\\(lsdb_gaia.dr4.TABLE_PATHS\\)") as excinfo:
        check_table("foo")
    assert "Did you mean" not in str(excinfo.value)


def test_open_gaia_dr4_validates_before_reading():
    """Wrong table names fail before any data or metadata is touched."""
    with pytest.raises(ValueError, match="Did you mean: gaia_source"):
        open_gaia_dr4({"gaiasource": ["ra"]})
