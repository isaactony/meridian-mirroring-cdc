import os
import sys
import time

# Fabric Spark runs in UTC. Pin the test process to UTC too, so collected timestamps compare as written.
os.environ["TZ"] = "UTC"
time.tzset()

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for folder in ("source", "gold", "deploy"):
    sys.path.insert(0, os.path.join(ROOT, folder))
