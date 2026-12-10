"""Run the dispatcher from any directory:  python solution/run_dispatcher.py [flags]

Equivalent to `cd solution && python -m dispatcher [flags]`. Relative --db / --output paths
are resolved against the directory you run it from."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dispatcher.__main__ import main  # noqa: E402

if __name__ == "__main__":
    main()
