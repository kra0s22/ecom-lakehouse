"""F2 · 06 - Skew (data skew).

Goal: create skew (one key with a huge number of rows), SEE it in the partition
sizes, and discuss how to mitigate it (AQE skew join, salting).

Run (repo root):
    python spark/jobs/06_skew.py
"""
from __future__ import annotations

from _spark import build_spark


def main() -> None:
    spark = build_spark("f2-skew")

    # 1: create a SKEWED DataFrame: key 1 with ~9000 rows and keys 2..100 with ~10 each
    #   hint: spark.createDataFrame(
    #       [(1, i) for i in range(9000)] + [(k, i) for k in range(2, 101) for i in range(10)],
    #       ["key", "val"])
    df_skewed = spark.createDataFrame(
        [(1, i) for i in range(9000)] + [(k, i) for k in range(2, 101) for i in range(10)],
        ["key", "val"],
    )
    # 2: partition by the key: df.repartition("key")
    skewed = df_skewed.repartition("key")
    print(skewed.rdd.glom().map(len).collect())

    # 3: print the number of rows per partition: df.rdd.glom().map(len).collect()
    #         -> you will see ONE huge partition (the skew)
    print(df_skewed.rdd.glom().map(len).collect())
    # 4 (concept): how would you mitigate it? -> AQE skew join, salting, filter NULLs
    mitigation_strategies = [
        "AQE skew join",
        "Salting",
        "Filter NULLs",
    ]
    for strategy in mitigation_strategies:
        print(f"Mitigation strategy: {strategy}")
        df_skewed.filter(df_skewed.key != 1).explain(True)  # 4: filter the skewed key and inspect the plan

    spark.stop()


if __name__ == "__main__":
    main()
