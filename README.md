# HealthSolver Data Engineering

A standalone, offline Python pipeline for aggregate analysis of synthetic claims. Run the tests with Python 3.11 or later.

    python -m unittest discover -s tests -v
    python -m pipeline.demo build/input
    python -m pipeline build/input build/demo.json --strict
    python benchmark.py

The [local benchmark](evidence/benchmark.json) uses generated records only. HealthSolver runs independently of this repository.
