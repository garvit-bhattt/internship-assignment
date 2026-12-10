"""Makes `import dispatcher` work for `pytest` run from the repo root or from solution/."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
