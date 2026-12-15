"""Check that scripts run with spark-submit can import the shared package.

spark-submit puts only the script's own folder (here work/checks/) on Python's
import path, so `import kloudkart` works only if work/ is added to PYTHONPATH,
which docker-compose.override.yml does. Modules that use PySpark (such as
kloudkart.schemas) import only under spark-submit, never under plain python.

Run:  docker compose exec spark spark-submit /home/jovyan/work/checks/check_imports.py
"""
import sys

try:
    import kloudkart
    from kloudkart import config, schemas
except ModuleNotFoundError as error:
    sys.exit(f"FAIL: {error}. Run this with spark-submit, and check PYTHONPATH in docker-compose.override.yml.")

print(f"OK: kloudkart imported from {kloudkart.__file__}")
print(f"OK: config knows datasets {sorted(config.DATASETS)}")
for name in ("CLICKSTREAM_OLD", "CLICKSTREAM_NEW", "ORDERS_V1", "ORDERS_V2", "PRODUCTS"):
    print(f"OK: schemas.{name} has {len(getattr(schemas, name).fields)} columns")
