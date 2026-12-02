"""Location of the Gaia DR4 bulk-download bucket."""

from upath import UPath

ESA_DR4_S3_ENDPOINT = "https://eu-1.cdn77-storage.com"

# Small blocks: s3fs default 50 MB read-ahead over-fetches column reads
GAIA_DR4 = UPath(
    "s3://gaia-dr4/Gaia/gdr4",
    anon=True,
    endpoint_url=ESA_DR4_S3_ENDPOINT,
    default_block_size=128 * 1024,
)
