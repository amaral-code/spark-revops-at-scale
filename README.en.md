# Spark at scale for RevOps · NovaTech

[![CI](https://github.com/amaral-code/spark-revops-at-scale/actions/workflows/ci.yml/badge.svg)](https://github.com/amaral-code/spark-revops-at-scale/actions/workflows/ci.yml) [![Release](https://img.shields.io/github/v/release/amaral-code/spark-revops-at-scale)](https://github.com/amaral-code/spark-revops-at-scale/releases)

[Português](README.md)

This is project 28 of the series.

## Explain it in 1 minute

1. **Problem:** the churn project (15) asked for product-usage data, which means tens of millions of events. Can pandas handle it? If not, how should the Spark job be shaped?
2. **Decision:**
   - the same computation in pandas and in PySpark, inside one container;
   - measured from 0.8M to 120M events;
   - each Spark setting measured on its own.
3. **Engineering:**
   - tests require identical tables from both engines;
   - each measurement is the median of 3 fresh-process runs;
   - memory includes the JVM, and I/O and shuffle figures come from Spark's API.
4. **Proof:**
   - pandas all-in-memory dies near 40M events.
   - At 120M, Spark takes 81 s and 4.8 GB.
   - A broadcast join cuts the time from 114 s to 71 s.
   - Month partitioning reads 190 MB instead of 1.59 GB.
5. **What went wrong:**
   - Two of my hypotheses were refuted: pre-aggregation gained nothing, and partitioning does not help filters on event time alone.
   - One feature saturated.

NovaTech's product-usage events, generated from 0.8 to 120 million, become churn features with PySpark. The same logic was also built in pandas to answer with numbers: **when Spark is worth it, and what partitioning, broadcast joins and shuffle partitions actually change.** The data is synthetic.

**Problem.** The [churn model](https://github.com/amaral-code/churn-prediction) (project 15) ended by recommending product-usage data. That data comes to tens of millions of events for 562 customers.

**Solution.**
- PySpark `local[8]` and pandas run in the same container: Python 3.11, Java 17, 8 cores, 7.7 GB.
- Both compute 9 point-in-time features per customer for each of the 15 quarterly snapshots, and 4 tests assert the two outputs are identical.
- Every measurement is the median of 3 fresh-process runs. It records peak memory (JVM included) and reads files, bytes, shuffle and task times from Spark's own REST API.
- There are 8 ADRs and 8 deviations, two of them refuted hypotheses, plus a runbook.

**Results.**

| Events | pandas, all in memory | pandas, one snapshot at a time | Spark |
| ---: | ---: | ---: | ---: |
| 0.79M | **0.8 s** | | 29.6 s |
| 15.5M | **11.6 s** | 13.6 s | 41.1 s |
| 39.9M | out of memory | **38.1 s** | 58.0 s |
| 120M | out of memory | 99.2 s (5.4 GB) | **81.1 s** (4.8 GB) |

At 120M events:
- **Broadcast join:** 114 s → 71 s, with shuffle cut from 1.26 GB to 207 MB.
- **Shuffle partitions:** 200 → 16 took it from 75.7 s to 61.6 s.
- **New-snapshot job, month partitions filtered on `mes`:** it reads 3 of 45 files (190 MB instead of 1.59 GB), 41.7 s → 30.8 s.
- **Month partitions filtered only on `ts`:** no gain.
- **Recomputing all 15 snapshots:** no layout helped.
- **Pre-aggregation:** no gain, because Spark's partial aggregation already does it.

The planted churn signal comes back: `tendencia` reaches AUC 0.759 on the same 153 churns as project 15.

**Limits.**
- Single machine, not a cluster: EMR needs a card, and Databricks CE can't be automated.
- pandas OOM is relative to 7.7 GB.
- DuckDB and Polars were not compared.
- The data is synthetic, with a planted effect.
- One feature (`adesao_30`) saturates.
- Times were measured with a warm disk cache.

Decisions: [docs/decisoes.md](docs/decisoes.md). Runbook: [docs/runbook.md](docs/runbook.md).

## License

MIT
