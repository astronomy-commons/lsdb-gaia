
# lsdb-gaia

Utilities for connecting Gaia DR4 with LSDB

[![Template](https://img.shields.io/badge/Template-LINCC%20Frameworks%20Python%20Project%20Template-brightgreen)](https://lincc-ppt.readthedocs.io/en/latest/)

[![PyPI](https://img.shields.io/pypi/v/lsdb-gaia?color=blue&logo=pypi&logoColor=white)](https://pypi.org/project/lsdb-gaia/)

This project was automatically generated using the LINCC-Frameworks
[python-project-template](https://github.com/lincc-frameworks/python-project-template).

## Installing

```
pip install lsdb-gaia
```

And that's it!

## Accessing Gaia DR4

Below is an example to pull in some smaller reference tables from Gaia DR4, including only the columns of interest:

```
import lsdb
from dask.distributed import Client

import lsdb_gaia

catalog = lsdb_gaia.open_gaia_dr4(
    {
        "rvs_epoch_parameters_single": [
            "rv_validity_flag",
            "radial_velocity",
            "radial_velocity_error",
            "obs_time_rv",
        ],
        "dr3_neighbourhood": ["dr3_source_id"],
    },
    search_filter=lsdb.ConeSearch(ra=13.15, dec=-72.8, radius_arcsec=2 * 3600),
)

# preview few rows:
head = catalog.head()
display(head)

# get all the data
with Client(n_workers=2, threads_per_worker=1) as client:
    display(client)
    df = catalog.compute()

# save dataframe, read back with nested_pandas.read_parquet("results.parquet")
df.to_parquet("results.parquet")
```

