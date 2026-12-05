"""Wait for a healthy registered stream before downstream scheduler steps."""
import argparse
import json
import time

from ecommerce.control import connect, job_catalog
from ecommerce.deploy import ready
from ecommerce.flink import Flink


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("health",))
    parser.add_argument("key", choices=sorted(job_catalog()))
    parser.add_argument("--timeout", type=int, default=180)
    args = parser.parse_args()
    with connect() as connection:
        status = ready(connection, Flink(), args.key, args.key in {"dim_date", "dim_geography"},
                       time.monotonic() + args.timeout)
    print(json.dumps(status, default=str))
