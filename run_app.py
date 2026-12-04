"""
Run the File Compare app from a source checkout:  python run_app.py

(When the package is installed, use:  python -m streaming_sql_engine.app)
"""

import sys
from pathlib import Path

# In a checkout the repository folder is the package itself, so its parent
# has to be importable.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from streaming_sql_engine.app.__main__ import main  # noqa: E402

if __name__ == "__main__":
    main()
