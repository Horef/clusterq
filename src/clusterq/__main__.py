"""`python -m clusterq`: the same command line as the `clusterq` script (clusterq.cli.main)."""

import sys

from .cli import main

sys.exit(main())
