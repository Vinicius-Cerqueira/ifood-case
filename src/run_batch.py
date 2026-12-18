"""Databricks job entry point for the batch workflow."""

import argparse
import os
import sys

sys.dont_write_bytecode = True

parser = argparse.ArgumentParser()
parser.add_argument("--root", required=True)
parser.add_argument("--config", default="config/batch.json")
args = parser.parse_args()
sys.path.insert(0, os.path.join(args.root, "src"))

from identity import print_code_identity  # noqa: E402

print_code_identity(args.root)

from batch.pipeline import main  # noqa: E402

main(["--config", os.path.join(args.root, args.config)])
