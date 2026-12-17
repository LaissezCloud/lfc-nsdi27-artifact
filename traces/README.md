# Traces

`python3 traces/fetch.py` downloads what is missing into `traces/cache/` (not part of
the repository, 25 MB) and checks every file by sha256. `./lc build` runs it.
`--verify` only checks; `--azure-excerpt` rebuilds the shipped Azure excerpt from
upstream and checks that it is byte-identical.

| file | used by | source | licence |
|---|---|---|---|
| `azure/AzureLLMInferenceTrace_code_1week.head20000.csv` (shipped, 824 KB) | infer-app (`fsms/llminfer_fsm.go`, `tracegen/azure2024llmtrace.go`) | Azure LLM inference trace 2024, code, 1 week ([description](https://github.com/Azure/AzurePublicDataset/blob/master/AzureLLMInferenceDataset2024.md)) | CC-BY-4.0 |
| `cache/madcim/powerdata_2019/*.csv.gz` (55 files, 2.7 MB) | cloud-madcim (`powerdata/googpower.go`) | Google PowerData 2019, `https://storage.googleapis.com/powerdata_2019/` ([description](https://github.com/google/cluster-data/blob/master/PowerData2019.md)) | CC-BY-4.0 |
| `cache/madcim/job_info_df.csv` (23 MB) | cloud-madcim (`clustertrace/alibabatrace.go`) | Alibaba clusterdata, `cluster-trace-v2026-spot-gpu`, commit `7deb28c` | none stated: the repository has no licence file, so we do not redistribute it |

## Azure trace excerpt

infer-app picks a start row `seekPoint = rng.Intn(100) * 100` (at most 9,900) from its
seed, skips that many rows and stops after 10,001 more
(`LoadAzureLLMCSVFromReader`), so it never reads past data row 19,901. The excerpt
is the header plus the first 20,000 rows.

It is byte-identical to the first 20,001 lines of the file published as a GitHub
release asset (sha256 `5fc223d97cd897c7f6e25df098dd4ac1f07cf287f9dd73b5ae868003b9bf3c4b`).
The blob-storage URL compiled into infer-app as a fallback no longer allows anonymous
reads (HTTP 409).
`./lc` always passes the excerpt as `LFC_INFER_TRACE_PATH`.

Attribution (requested by the dataset owners): J. Stojkovic, C. Zhang, Í. Goiri,
J. Torrellas, E. Choukse. "DynamoLLM: Designing LLM Inference Clusters for
Performance and Energy Efficiency", HPCA 2025. The data is licensed under
[CC-BY-4.0](https://github.com/Azure/AzurePublicDataset/blob/master/LICENSE); the
excerpt is unmodified apart from the truncation.

## cloud-madcim traces

cloud-madcim loads all 55 power files and the Alibaba file at start-up and exits if
any cannot be loaded. We pin the Alibaba file to `7deb28c`, the last commit that
changed it (2025-07-25). With the default `MADCIM_POWER_PRICE_SCALE=0` the power
data does not enter any price; `power_steering` sets a non-zero scale.
