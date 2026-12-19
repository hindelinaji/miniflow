"""Start MiniFlow/SOAR mini with one command."""
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).parent


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "seed":
        import seed
        print("Seeded:", *seed.seed())
    else:
        process = subprocess.Popen([sys.executable, str(ROOT / "server.py")], cwd=ROOT)
        try:
            raise SystemExit(process.wait())
        except KeyboardInterrupt:
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.terminate()
                process.wait()
            raise SystemExit(130) from None
