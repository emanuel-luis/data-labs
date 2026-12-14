# One Commit or a Thousand: What Small Files Cost DuckDB, Polars and Spark Reading a Delta Table

Reproducible demo of the experiment behind the LinkedIn article of the same name.

## Median read time per query (cold = fresh handle, warm = reused handle)

| State | Query | Cold DuckDB | Cold Polars | Cold Spark | Warm DuckDB | Warm Polars | Warm Spark |
| - | - | - | - | - | - | - | - |
| A 1 commit | count | **0.010 s** | 0.011 s | 3.991 s | 0.009 s | **0.002 s** | 0.416 s |
| A 1 commit | day_sum | 0.041 s | **0.034 s** | 2.439 s | **0.017 s** | 0.018 s | 0.421 s |
| A 1 commit | group_by | **0.024 s** | 0.032 s | 2.214 s | 0.025 s | **0.014 s** | 0.845 s |
| B 1k commits | count | 1.342 s | **0.975 s** | 4.153 s | 1.185 s | **0.094 s** | 0.368 s |
| B 1k commits | day_sum | 1.048 s | **0.949 s** | 7.869 s | 1.123 s | **0.012 s** | 0.889 s |
| B 1k commits | group_by | 1.181 s | **0.974 s** | 3.903 s | 1.322 s | **0.142 s** | 1.530 s |
| B checkpoint | count | **0.116 s** | 0.125 s | 2.165 s | **0.105 s** | 0.112 s | 0.318 s |
| B checkpoint | day_sum | **0.030 s** | 0.049 s | 2.347 s | 0.028 s | **0.016 s** | 0.532 s |
| B checkpoint | group_by | **0.121 s** | 0.168 s | 3.039 s | **0.121 s** | 0.126 s | 1.825 s |
| B compacted | count | 0.042 s | **0.028 s** | 2.252 s | 0.035 s | **0.002 s** | 0.259 s |
| B compacted | day_sum | **0.047 s** | 0.048 s | 2.118 s | 0.041 s | **0.020 s** | 0.406 s |
| B compacted | group_by | 0.041 s | **0.039 s** | 2.029 s | 0.042 s | **0.019 s** | 0.592 s |

## Charts

![chart-1](chart-1.png)
![chart-2](chart-2.png)
![chart-3](chart-3.png)
![summary](summary.png)

## How to run

With [uv](https://docs.astral.sh/uv/) installed:

```
uv run lab.py
```

The script declares its libraries in a PEP 723 header, so uv builds the environment itself. It writes its tables under a local folder and results.json next to it.

Spark needs Java 17 or newer on the PATH. The first run fetches the Delta jars.

## Versions

- duckdb 2.0.1
- polars 2.2.0
- pyarrow 26.0.1
- numpy 2.5.5
- deltalake 1.7.0
- pyspark 4.3.0
- delta-spark 4.5.0

Timings in the article were taken on a machine with 16 CPUs; yours will differ.
