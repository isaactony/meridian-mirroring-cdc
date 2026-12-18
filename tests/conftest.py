import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for folder in ("source", "gold", "deploy"):
    sys.path.insert(0, os.path.join(ROOT, folder))
