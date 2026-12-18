"""Download and verify source files before starting the declarative pipeline."""

import argparse
import os
import sys

sys.dont_write_bytecode = True

parser = argparse.ArgumentParser()
parser.add_argument("--root", required=True)
parser.add_argument("--config", default="config/sdp.json")
args = parser.parse_args()
sys.path.insert(0, os.path.join(args.root, "src"))

from identity import print_code_identity  # noqa: E402

print_code_identity(args.root)

from sdp.staging import main  # noqa: E402

main(["--config", os.path.join(args.root, args.config)])
