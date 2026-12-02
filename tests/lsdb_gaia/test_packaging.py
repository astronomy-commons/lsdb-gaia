import lsdb_gaia


def test_version():
    """Check to see that we can get the package version"""
    assert lsdb_gaia.__version__ is not None
