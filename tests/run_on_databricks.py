"""Run pytest on Databricks and save the JUnit report in the test volume.

The optional test pipeline ID enables end-to-end SDP updates."""

import argparse
import os
import sys

sys.dont_write_bytecode = True

parser = argparse.ArgumentParser()
parser.add_argument("--root", required=True)
parser.add_argument("--base", required=True)
parser.add_argument("--schema", required=True)
parser.add_argument("--junit", required=True)
parser.add_argument("--filter-expr", default="")
parser.add_argument("--test-pipeline", default="")
args = parser.parse_args()

os.environ["IFOOD_TEST_BASE"] = args.base
os.environ["IFOOD_TEST_SCHEMA"] = args.schema
if args.test_pipeline:
    os.environ["IFOOD_SDP_TEST_PIPELINE"] = args.test_pipeline
os.chdir(args.root)
sys.path.insert(0, os.path.join(args.root, "src"))

from identity import print_code_identity  # noqa: E402

print_code_identity(args.root)

import pyspark  # noqa: E402
import pytest  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

print(f"spark.version={SparkSession.builder.getOrCreate().version}")
print(f"pyspark.__version__={pyspark.__version__}")
print(f"python={sys.version.split()[0]} pytest={pytest.__version__}")
try:
    import databricks.sdk  # noqa: E402

    print(f"databricks-sdk={databricks.sdk.version.__version__}")
except Exception as error:  # noqa: BLE001
    print(f"databricks-sdk unavailable: {error}")

options = ["-v", "-rA", "-p", "no:cacheprovider", f"--junitxml={args.junit}"]
if args.filter_expr.strip():
    options += ["-k", args.filter_expr.strip()]
exit_code = pytest.main([*options, "tests"])
print(f"pytest finished with exit code {int(exit_code)}")
if exit_code != 0:
    raise SystemExit(int(exit_code))
