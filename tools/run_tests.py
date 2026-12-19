"""Run tests using temporary data and an optional disposable PostgreSQL target."""
import os
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main():
    with tempfile.TemporaryDirectory(prefix="miniflow-tests-") as directory:
        root = Path(directory)
        env = os.environ.copy()
        env.update(
            DATABASE_URL="sqlite:///" + (root / "app.db").as_posix(),
            WAREHOUSE_DATABASE_URL="sqlite:///" + (root / "warehouse.db").as_posix(),
            ASSETS_DATABASE_URL="sqlite:///" + (root / "assets.db").as_posix(),
            PROJECT_DIR=str(root), DATASET_PATH="", MINIFLOW_LOG_DIR=str(root),
            DATA_UPLOAD_DIR=str(root / "uploads"), PYTHONDONTWRITEBYTECODE="1",
        )
        return subprocess.call([sys.executable, "-B", "-m", "unittest", "discover",
                                "-s", "tests", "-v", *sys.argv[1:]], cwd=ROOT, env=env)


if __name__ == "__main__":
    raise SystemExit(main())
