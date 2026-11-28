# 上流（aws/aws-emulator）への報告の下書き

aws/aws-emulator は PR を受け付けていないので、本物との差は [GitHub Issues](https://github.com/aws/aws-emulator/issues) に報告します。
README が求めている内容は「サービス、操作、SDK とバージョン、送ったリクエスト、本物の AWS との応答の違い」です。

今回の結果のうち、リポジトリの `issues/things-that-do-not-work/`（v1.0.382 時点）をキーワードで探しても見つからなかったものを下書きにしました。

**出す前にやること**：どちらも「本物ではこう返る」の部分は公式ドキュメントからの期待値です。`TARGET=aws python -m probe.run glue` を流して、
`results/aws.json` で本物の応答を確かめてから出してください。

すでに記録されていたもの（報告は不要）：Athena と Redshift Data の SQL が SQLite で実行されること、Athena が Parquet を読めないこと、
GetRecords がスロットリングされないこと、EMR Serverless のジョブが実行されないこと、S3 Tables の Iceberg REST の `/v1/config`。

---

## 1. Glue: BatchGetPartition returns no UnprocessedKeys for partitions that do not exist

- **Service / operation**: AWS Glue, `BatchGetPartition`
- **Emulator**: v1.0.382 (built from source, commit a978cc2)
- **SDK**: boto3 1.44.2

**Request**

A table `events` partitioned by `dt` with partitions `2026-11-01` … `2026-11-05`.

```python
glue.batch_get_partition(
    DatabaseName=db, TableName="events",
    PartitionsToGet=[{"Values": ["2026-11-01"]}, {"Values": ["2026-11-02"]}, {"Values": ["2099-01-01"]}])
```

**Emulator**

`Partitions` has the 2 existing partitions. `UnprocessedKeys` is empty.

**Expected (AWS)**

`Partitions` has the 2 existing partitions and `UnprocessedKeys` has `[{"Values": ["2099-01-01"]}]`
("A list of the partition values in the request for which partitions were not returned").

**Why it matters**

Code that uses `UnprocessedKeys` to decide which partitions to create (a common "ensure partitions exist" step in ingestion jobs)
sees no missing partition and skips the create.

---

## 2. Glue: the in-process PySpark runtime has no filter / groupBy / join / spark.sql / pyspark.sql.functions / Parquet writer

- **Service / operation**: AWS Glue, `StartJobRun` (`glueetl`, Glue 5.0)
- **Emulator**: v1.0.382 (built from source, commit a978cc2)

A job script that tries each operation in its own `try` block and writes the outcome to S3
(`probe/scenarios/glue.py`, `SPARK_SCRIPT`) gives:

| Operation | Emulator |
|---|---|
| `spark.read.csv`, `df.select`, `df.collect`, `df.count`, `spark.createDataFrame` | works |
| `df.write.csv`, `df.write.json` | works |
| `create_dynamic_frame.from_catalog` / `from_options`, `toDF`, `ApplyMapping`, `DynamicFrame.filter`, `Job.init` / `commit` | works |
| `df.filter`, `df.withColumn`, `df.groupBy`, `df.join`, `df.orderBy`, `df.distinct` | `AttributeError: 'DataFrame' object has no attribute ...` |
| `df.createOrReplaceTempView` + `spark.sql` | `AttributeError` |
| `from pyspark.sql import functions` | `ImportError` |
| `df.write.parquet`, `write_dynamic_frame` with `format="parquet"` | `AttributeError` / `UnwritableFormat` |

The failures are loud (the run ends `FAILED` with the Python error), which is good.
The request is for the missing DataFrame operations, since almost every Glue ETL script uses at least one of them.
