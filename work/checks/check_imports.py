"""Check that a script run with spark-submit can import the shared package.

spark-submit puts only the script's own folder (here work/checks/) on Python's
import path, so `import kloudkart` works only if work/ is added to PYTHONPATH,
which docker-compose.override.yml does.

Run:  docker compose exec spark spark-submit /home/jovyan/work/checks/check_imports.py
"""
import sys

try:
    import kloudkart
except ModuleNotFoundError as error:
    sys.exit(f"FAIL: {error}. Is PYTHONPATH set to /home/jovyan/work? See docker-compose.override.yml.")

print(f"OK: kloudkart imported from {kloudkart.__file__}")
