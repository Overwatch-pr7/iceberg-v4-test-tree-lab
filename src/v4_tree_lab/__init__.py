"""v4-tree-lab: simulator and benchmark for Apache Iceberg v4 Adaptive Metadata Trees.

Subpackages (added as they are implemented):
    io         - virtual cloud object store with real bytes and a latency model
    workloads  - deterministic workload trace generators (W1-W5)
    engines    - Iceberg v3 baseline and v4 adaptive tree metadata engines
    policies   - tree maintenance policies (heuristics and learned controllers)
    metrics    - per-step telemetry logging
"""

__version__ = "0.1.0"
