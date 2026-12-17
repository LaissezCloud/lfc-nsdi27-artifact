# Price response

**Codename:** `price_response`

This experiment corresponds to `Figure 7`. It takes ~2 mins to run each of the three data points.

## Overview

In this experiment, tenants run on 2 H100 and 2 A100 nodes under LaissezCloud, and we record all prices and placements. `lfc/single` runs one batch tenant and `lfc/batch4` runs four. In `lfc-arrival/arrival`, a case constructed for this figure, a training tenant joins a batch tenant and raises the H100 price.

## Running Experiments

```bash
# In the repository root
$ ./lc run price_response
```

## Processing Output

```bash
$ ./lc plot price_response --data price_response/out
```

This generates a graph `price_response_<name>.pdf` for each data point, with prices as a heat map and the placements of the tenants on top.

In our results in `updated/`, the H100 price reaches 2.97 in `arrival`, and stays between 0.50 and 1.00 in the other two.
