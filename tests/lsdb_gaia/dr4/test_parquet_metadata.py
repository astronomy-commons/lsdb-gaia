import pyarrow as pa
import pytest

import lsdb_gaia.dr4.parquet_metadata as parquet_metadata
from lsdb_gaia.dr4.parquet_metadata import cache_dir, list_data_files, read_schema


def test_cache_dir_precedence(monkeypatch, tmp_path):
    """CACHE_DIR wins over LSDB_GAIA_CACHE_DIR, which wins over XDG_CACHE_HOME."""
    monkeypatch.setattr(parquet_metadata, "CACHE_DIR", None)
    monkeypatch.delenv("LSDB_GAIA_CACHE_DIR", raising=False)
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "xdg"))
    assert cache_dir() == tmp_path / "xdg" / "lsdb_gaia" / "dr4"

    monkeypatch.setenv("LSDB_GAIA_CACHE_DIR", str(tmp_path / "env"))
    assert cache_dir() == tmp_path / "env"

    monkeypatch.setattr(parquet_metadata, "CACHE_DIR", tmp_path / "global")
    assert cache_dir() == tmp_path / "global"


class _FakeRemoteFile:
    """Stands in for a remote ``_data_file_sizes.txt`` and counts reads."""

    def __init__(self, text):
        self.text = text
        self.reads = 0

    def __truediv__(self, name):
        assert name == "_data_file_sizes.txt"
        return self

    def read_text(self):
        self.reads += 1
        return self.text


def test_list_data_files_caches_on_first_use(monkeypatch, tmp_path):
    """The published file list is fetched once, cached, and parsed into relative paths."""
    remote = _FakeRemoteFile(
        "./data/region=000/sector_001/T_000_001_001.parquet\t123\n"
        "./data/region=0010/sector_001/T_0010_001_001.parquet\t456\n"
    )
    monkeypatch.setattr(parquet_metadata, "CACHE_DIR", tmp_path)
    monkeypatch.setattr(parquet_metadata, "table_dir", lambda table: remote)

    expected = [
        "data/region=000/sector_001/T_000_001_001.parquet",
        "data/region=0010/sector_001/T_0010_001_001.parquet",
    ]
    assert list_data_files("vari_summary") == expected
    assert list_data_files("vari_summary") == expected
    assert remote.reads == 1
    cached = tmp_path / "data_file_sizes" / "vari_summary.txt"
    assert [p.name for p in cached.parent.iterdir()] == [cached.name]


def test_read_schema_caches_on_first_use(monkeypatch, tmp_path):
    """The schema is fetched once, written to the cache directory, and then read from it."""
    schema = pa.schema([("source_id", pa.int64()), ("radial_velocity", pa.float32())])
    calls = []

    def fake_fetch(table):
        calls.append(table)
        return schema

    monkeypatch.setattr(parquet_metadata, "CACHE_DIR", tmp_path)
    monkeypatch.setattr(parquet_metadata, "fetch_schema", fake_fetch)

    assert read_schema("rvs_epoch_parameters_single").equals(schema)
    assert read_schema("rvs_epoch_parameters_single").equals(schema)
    assert calls == ["rvs_epoch_parameters_single"]
    cached = tmp_path / "common_metadata" / "rvs_epoch_parameters_single.parquet"
    assert [p.name for p in cached.parent.iterdir()] == [cached.name]


@pytest.mark.parametrize("read", [list_data_files, read_schema])
def test_unknown_table_rejected_before_caching(monkeypatch, tmp_path, read):
    """Unknown tables fail with the usual suggestions, before touching the cache."""
    monkeypatch.setattr(parquet_metadata, "CACHE_DIR", tmp_path)
    with pytest.raises(ValueError, match="Did you mean: gaia_source"):
        read("gaiasource")
    assert not any(tmp_path.iterdir())
