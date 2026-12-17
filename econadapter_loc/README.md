# EconAdapter lines of code

**Codename:** `econadapter_loc`

This experiment corresponds to `Table 2` (§5.5.3). It takes under a second and needs no Docker.

## Overview

The table reports how many lines of pricing and profiling code it takes to connect an autoscaler or an operator policy to LaissezCloud. `count_loc.py` counts the code in `evaluation/` with a fixed rule: one counted unit is one Go function, and a line counts if it is neither blank nor comment-only; a second count also leaves out logging statements. The `SPEC` table at the top of `count_loc.py` lists the files and functions counted per row. The helpers that hold the valuation of the evaluation's tenants are counted in a separate column. The counts differ from the paper's for the Dynamo profile and the Sailor and Parabricks rows.

## Running Experiments

```bash
# In the repository root
$ python3 econadapter_loc/count_loc.py            # table; --json for machine-readable output
```

## Processing Output

The script prints the table directly; `loc_counts.txt` is its output for the included code.
