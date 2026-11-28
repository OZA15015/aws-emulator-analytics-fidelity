"""AWS Glue：Data Catalog（データベース・テーブル・パーティション）、クローラ、ジョブ。

「動いたか」の確認：
- 作ったテーブルとパーティションが Get 系で同じ内容で返るか
- クローラが S3 のファイルからテーブルを作り、列を推定するか
- ジョブを 4 種類流す：boto3 だけの Spark ジョブ／Python シェル／GlueContext を使う Spark ジョブ／
  S3 権限のないロールのジョブ。終了状態と、スクリプトが S3 に書いた結果を見る
"""
from __future__ import annotations

import json

from ..core import Recorder, client, run_scenario, short_id, timeout_for
from ..setup_common import create_bucket, empty_and_delete_bucket, create_role, delete_role

CSV = "id,name,score\n1,alice,90\n2,bob,75\n3,carol,82\n4,dave,60\n5,erin,95\n"
CSV_NO_HEADER = CSV.split("\n", 1)[1]

JOB_SCRIPT = """
import sys
import boto3
from awsglue.utils import getResolvedOptions
args = getResolvedOptions(sys.argv, ["bucket", "out"])
boto3.client("s3").put_object(Bucket=args["bucket"], Key=args["out"] + "/done.txt", Body=b"glue job ran")
"""

# Spark / Glue ETL ライブラリの操作を 1 つずつ試し、結果を report.json に書くジョブ。
# 1 つの操作が失敗してもジョブは止めず、どの操作が使えるかを全部調べる。
SPARK_SCRIPT = """
import sys, json, boto3
from awsglue.utils import getResolvedOptions
args = getResolvedOptions(sys.argv, ["bucket", "out", "database"])
B, OUT, DB = args["bucket"], args["out"], args["database"]
report = {}

def t(name, fn):
    try:
        report[name] = fn()
    except BaseException as e:
        report[name] = "NG " + type(e).__name__ + ": " + str(e)[:90]

from awsglue.context import GlueContext
from pyspark.context import SparkContext
glue = GlueContext(SparkContext.getOrCreate())
spark = glue.spark_session
df = spark.read.option("header", "true").csv(f"s3://{B}/data/scores/")

t("spark.read.csv → count", lambda: df.count())
t("df.select", lambda: len(df.select("id", "name").collect()))
t("df.filter", lambda: df.filter(df.score > 80).count())
t("df.withColumn", lambda: len(df.withColumn("double", df.score * 2).collect()))
t("df.groupBy().count()", lambda: len(df.groupBy("name").count().collect()))
t("df.join", lambda: df.join(df.select("id"), "id").count())
t("df.orderBy", lambda: df.orderBy("score").collect()[0]["name"])
t("df.distinct", lambda: df.select("name").distinct().count())
t("spark.createDataFrame", lambda: spark.createDataFrame([(1, "a")], ["id", "t"]).count())

def sql():
    df.createOrReplaceTempView("v")
    return spark.sql("SELECT count(*) AS n FROM v WHERE score > 80").collect()[0]["n"]
t("spark.sql", sql)

def functions():
    from pyspark.sql import functions as F
    return df.agg(F.max(F.col("score").cast("int")).alias("m")).collect()[0]["m"]
t("pyspark.sql.functions", functions)

t("df.write.csv", lambda: df.write.mode("overwrite").csv(f"s3://{B}/{OUT}/csv/") or "written")
t("df.write.json", lambda: df.write.mode("overwrite").json(f"s3://{B}/{OUT}/json/") or "written")
t("df.write.parquet", lambda: df.write.mode("overwrite").parquet(f"s3://{B}/{OUT}/parquet/") or "written")

dyf = None
def from_catalog():
    global dyf
    dyf = glue.create_dynamic_frame.from_catalog(database=DB, table_name="spark_src")
    return dyf.count()
t("DynamicFrame from_catalog → count", from_catalog)
t("DynamicFrame from_options（S3 の CSV）", lambda: glue.create_dynamic_frame.from_options(
    "s3", {"paths": [f"s3://{B}/data/scores/"]}, format="csv", format_options={"withHeader": True}).count())
t("DynamicFrame.toDF", lambda: dyf.toDF().count())
def apply_mapping():
    from awsglue.transforms import ApplyMapping
    return ApplyMapping.apply(frame=dyf, mappings=[("id", "int", "id", "long"), ("score", "int", "score", "long")]).count()
t("ApplyMapping", apply_mapping)
t("DynamicFrame.filter", lambda: dyf.filter(lambda r: r["score"] > 80).count())
t("write_dynamic_frame（Parquet）", lambda: (glue.write_dynamic_frame.from_options(
    frame=dyf, connection_type="s3", connection_options={"path": f"s3://{B}/{OUT}/dyf-parquet/"}, format="parquet"), "written")[1])

def job():
    from awsglue.job import Job
    j = Job(glue)
    j.init("probe", {"JOB_NAME": "probe"})
    j.commit()
    return "committed"
t("Job.init / Job.commit", job)

boto3.client("s3").put_object(Bucket=B, Key=f"{OUT}/report.json", Body=json.dumps(report, default=str).encode())
"""

# 各操作で期待する結果（scores は 5 行、score > 80 は 3 行、名前は 5 種類）
SPARK_EXPECTED = {
    "spark.read.csv → count": 5, "df.select": 5, "df.filter": 3, "df.withColumn": 5, "df.groupBy().count()": 5,
    "df.join": 5, "df.orderBy": "dave", "df.distinct": 5, "spark.createDataFrame": 1, "spark.sql": 3,
    "pyspark.sql.functions": 95, "df.write.csv": "written", "df.write.json": "written", "df.write.parquet": "written",
    "DynamicFrame from_catalog → count": 5, "DynamicFrame from_options（S3 の CSV）": 5, "DynamicFrame.toDF": 5,
    "ApplyMapping": 5, "DynamicFrame.filter": 3, "write_dynamic_frame（Parquet）": "written", "Job.init / Job.commit": "committed",
}
SPARK_OUTPUTS = {"df.write.csv": "csv/", "df.write.json": "json/", "df.write.parquet": "parquet/", "write_dynamic_frame（Parquet）": "dyf-parquet/"}


def _table_input(name: str, bucket: str, partitioned: bool = False) -> dict:
    t = {
        "Name": name,
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {"classification": "csv", "skip.header.line.count": "1"},
        "StorageDescriptor": {
            "Columns": [{"Name": "id", "Type": "int"}, {"Name": "name", "Type": "string"}, {"Name": "score", "Type": "int"}],
            "Location": f"s3://{bucket}/data/{name}/",
            "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
            "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                          "Parameters": {"field.delim": ","}},
        },
    }
    if partitioned:
        t["PartitionKeys"] = [{"Name": "dt", "Type": "string"}]
    return t


TERMINAL = ("SUCCEEDED", "FAILED", "ERROR", "TIMEOUT", "STOPPED")


def _catalog(rec: Recorder, g, db: str, bucket: str) -> None:
    rec.call(g, "get_database", note="存在しないデータベース", expect_error=True, Name=f"missing_{short_id()}")
    rec.call(g, "create_database", DatabaseInput={"Name": db, "Description": "probe"})
    rec.defer(lambda: g.delete_database(Name=db))
    rec.call(g, "get_database", Name=db)
    rec.call(g, "get_databases")

    rec.call(g, "create_table", DatabaseName=db, TableInput=_table_input("scores", bucket))
    t = rec.call(g, "get_table", DatabaseName=db, Name="scores")
    if t:
        cols = [c["Name"] for c in t["Table"]["StorageDescriptor"]["Columns"]]
        rec.check("GetTable の列が CreateTable と同じ", cols == ["id", "name", "score"], ",".join(cols), silent=True)
    rec.call(g, "get_table", note="存在しないテーブル", expect_error=True, DatabaseName=db, Name="missing")
    rec.call(g, "create_table", note="同じ名前でもう一度", expect_error=True, DatabaseName=db, TableInput=_table_input("scores", bucket))
    rec.call(g, "get_tables", DatabaseName=db)
    rec.call(g, "update_table", DatabaseName=db, TableInput=dict(_table_input("scores", bucket), Description="updated"))
    v = rec.call(g, "get_table_versions", DatabaseName=db, TableName="scores")
    if v is not None:
        rec.check("UpdateTable のあとテーブルのバージョンが 2 つになる", len(v.get("TableVersions", [])) == 2,
                  f"{len(v.get('TableVersions', []))} 個", silent=True)
    rec.call(g, "search_tables", SearchText="scores")

    # Spark のジョブが from_catalog で読むテーブル（ヘッダーなしの CSV）
    src = _table_input("spark_src", bucket)
    src["Parameters"] = {"classification": "csv"}
    g.create_table(DatabaseName=db, TableInput=src)

    # パーティション
    rec.call(g, "create_table", note="パーティション付き", DatabaseName=db, TableInput=_table_input("events", bucket, True))
    sd = _table_input("events", bucket)["StorageDescriptor"]

    def part(day: int) -> dict:
        return {"Values": [f"2026-11-0{day}"], "StorageDescriptor": dict(sd, Location=f"s3://{bucket}/data/events/dt=2026-11-0{day}/")}

    rec.call(g, "create_partition", DatabaseName=db, TableName="events", PartitionInput=part(1))
    rec.call(g, "batch_create_partition", DatabaseName=db, TableName="events", PartitionInputList=[part(d) for d in range(2, 6)])
    parts = rec.call(g, "get_partitions", DatabaseName=db, TableName="events")
    if parts is not None:
        n = len(parts.get("Partitions", []))
        rec.check("GetPartitions で 5 件返る", n == 5, f"{n} 件", silent=True)
    else:
        rec.check("GetPartitions で 5 件返る", False, f"{rec.calls[-1].status} {rec.calls[-1].error_code}")
    filtered = rec.call(g, "get_partitions", note="Expression で絞り込み", DatabaseName=db, TableName="events",
                        Expression="dt >= '2026-11-04'")
    if filtered is not None:
        n = len(filtered.get("Partitions", []))
        rec.check("GetPartitions の Expression（dt >= '2026-11-04'）で 2 件に絞れる", n == 2, f"{n} 件", silent=True)
    else:
        rec.check("GetPartitions の Expression（dt >= '2026-11-04'）で 2 件に絞れる", False,
                  f"{rec.calls[-1].status} {rec.calls[-1].error_code}")
    rec.call(g, "get_partition", DatabaseName=db, TableName="events", PartitionValues=["2026-11-01"])
    b = rec.call(g, "batch_get_partition", DatabaseName=db, TableName="events",
                 PartitionsToGet=[{"Values": ["2026-11-01"]}, {"Values": ["2026-11-02"]}, {"Values": ["2099-01-01"]}])
    if b is not None:
        rec.check("BatchGetPartition が、ある 2 件を返し、ない 1 件を UnprocessedKeys に入れる",
                  len(b.get("Partitions", [])) == 2 and len(b.get("UnprocessedKeys", [])) == 1,
                  f"返却 {len(b.get('Partitions', []))} 件 / 未処理 {len(b.get('UnprocessedKeys', []))} 件", silent=True)
    rec.call(g, "create_partition_index", DatabaseName=db, TableName="events",
             PartitionIndex={"Keys": ["dt"], "IndexName": "dt_idx"})
    rec.call(g, "get_partition_indexes", DatabaseName=db, TableName="events")
    rec.call(g, "batch_delete_partition", DatabaseName=db, TableName="events", PartitionsToDelete=[{"Values": ["2026-11-05"]}])


def _crawler(rec: Recorder, g, db: str, bucket: str, role_arn: str) -> None:
    crawler = f"probe-crawler-{short_id()}"
    if not rec.call(g, "create_crawler", Name=crawler, Role=role_arn, DatabaseName=db,
                    Targets={"S3Targets": [{"Path": f"s3://{bucket}/data/crawl/"}]}):
        return
    rec.defer(lambda: g.delete_crawler(Name=crawler))
    rec.call(g, "get_crawler", Name=crawler)
    if rec.call(g, "start_crawler", Name=crawler):
        def done():
            c = g.get_crawler(Name=crawler)["Crawler"]
            return c["State"] == "READY" and c.get("LastCrawl", {}).get("Status") is not None, c["State"]

        ok, detail = rec.wait_for("crawler", done, timeout_for(600), interval=10)
        rec.check("クローラが完了する", ok, detail)
        tables = {t["Name"]: t for t in g.get_tables(DatabaseName=db)["TableList"]}
        rec.check("クローラが crawl テーブルを作る", "crawl" in tables, ",".join(sorted(tables)))
        if "crawl" in tables:
            cols = [(c["Name"], c["Type"]) for c in tables["crawl"]["StorageDescriptor"]["Columns"]]
            rec.check("クローラが CSV のヘッダーと型（id bigint, name string, score bigint）を推定する",
                      cols == [("id", "bigint"), ("name", "string"), ("score", "bigint")],
                      ", ".join(f"{n} {ty}" for n, ty in cols), silent=True)
    rec.call(g, "get_crawler_metrics", CrawlerNameList=[crawler])
    rec.call(g, "delete_crawler", Name=crawler)


def _spark_surface(rec: Recorder, s3, bucket: str, state: str, detail: str) -> None:
    """Spark の操作ごとの結果（ジョブが書いた report.json）を、1 操作 = 1 確認として記録する。"""
    try:
        report = json.loads(s3.get_object(Bucket=bucket, Key="out-spark/report.json")["Body"].read())
    except Exception:  # noqa: BLE001  レポートがない = ジョブが最初の import などで止まった
        rec.check("Spark：ジョブが最後まで走り、操作ごとの結果を書き出す", False, detail)
        return
    rec.check("Spark：ジョブが最後まで走り、操作ごとの結果を書き出す", state == "SUCCEEDED", detail)
    for name, expected in SPARK_EXPECTED.items():
        got = report.get(name, "NG 結果なし")
        failed_loudly = isinstance(got, str) and got.startswith("NG ")
        passed = got == expected
        if passed and name in SPARK_OUTPUTS:  # 書き込みは、実際にオブジェクトができたかまで見る
            n = len(s3.list_objects_v2(Bucket=bucket, Prefix=f"out-spark/{SPARK_OUTPUTS[name]}").get("Contents", []))
            passed, got = n > 0, f"written（{n} 個）" if n else "例外は出なかったが、オブジェクトがない"
            failed_loudly = False
        rec.check(f"Spark：{name}", passed, str(got)[3:] if failed_loudly else str(got), silent=not failed_loudly)


def _jobs(rec: Recorder, g, s3, bucket: str, role_arn: str, noperm_arn: str, db: str) -> None:
    sid = short_id()
    spark_cmd = {"GlueVersion": "5.0", "WorkerType": "G.1X", "NumberOfWorkers": 2}
    jobs = {
        # 名前: (スクリプト, CreateJob の引数, ロール, SUCCEEDED を期待するか)
        "boto3": ("job.py", dict(spark_cmd, Command={"Name": "glueetl", "PythonVersion": "3"}), role_arn, True),
        "pythonshell": ("job.py", {"MaxCapacity": 0.0625, "Command": {"Name": "pythonshell", "PythonVersion": "3.9"}}, role_arn, True),
        "spark": ("spark_job.py", dict(spark_cmd, Command={"Name": "glueetl", "PythonVersion": "3"}), role_arn, None),
        "noperm": ("job.py", dict(spark_cmd, Command={"Name": "glueetl", "PythonVersion": "3"}), noperm_arn, False),
    }
    labels = {"boto3": "boto3 だけの Spark ジョブ", "pythonshell": "Python シェルジョブ",
              "spark": "Spark の操作を一通り試すジョブ", "noperm": "S3 権限のないロールのジョブ"}
    runs: dict[str, tuple[str, str]] = {}
    for i, (key, (script, args, role, _)) in enumerate(jobs.items()):
        name = f"probe-{key}-{sid}"
        command = dict(args.pop("Command"), ScriptLocation=f"s3://{bucket}/scripts/{script}")
        if not rec.call(g, "create_job", note=labels[key], Name=name, Role=role, Command=command,
                        DefaultArguments={"--bucket": bucket, "--out": f"out-{key}", "--database": db}, **args):
            rec.check(f"{labels[key]}：ジョブを作れる", False, f"{rec.calls[-1].status} {rec.calls[-1].error_code}")
            continue
        rec.defer(lambda n=name: g.delete_job(JobName=n))
        if i == 0:
            rec.call(g, "get_job", JobName=name)
        r = rec.call(g, "start_job_run", note=labels[key], JobName=name)
        if r:
            runs[key] = (name, r["JobRunId"])

    def all_done():
        states = {key: g.get_job_run(JobName=n, RunId=rid)["JobRun"]["JobRunState"] for key, (n, rid) in runs.items()}
        return all(v in TERMINAL for v in states.values()), str(states)

    rec.wait_for("jobs", all_done, timeout_for(1200), interval=10)
    for i, (key, (name, run_id)) in enumerate(runs.items()):
        r = rec.call(g, "get_job_run", note=None if i == 0 else "repeat", JobName=name, RunId=run_id)
        jr = r["JobRun"] if r else {}
        state = jr.get("JobRunState", "?")
        detail = f"{state} {jr.get('ErrorMessage', '')[:70]}".strip()
        out = s3.list_objects_v2(Bucket=bucket, Prefix=f"out-{key}/").get("Contents", [])
        if key == "spark":
            _spark_surface(rec, s3, bucket, state, detail)
        elif jobs[key][3]:
            rec.check(f"{labels[key]}：SUCCEEDED になる", state == "SUCCEEDED", detail)
            # SUCCEEDED なのに結果がない = 実行されていないのに成功と報告している
            rec.check(f"{labels[key]}：スクリプトが S3 に結果を書く", bool(out), f"{len(out)} 個", silent=state == "SUCCEEDED")
        else:
            rec.check(f"{labels[key]}：失敗する（S3 に書けない）", state != "SUCCEEDED" and not out,
                      f"{detail} / 出力 {len(out)} 個", silent=True)
    if "boto3" in runs:
        rec.call(g, "get_job_runs", JobName=runs["boto3"][0])
    for i, (name, _) in enumerate(runs.values()):
        rec.call(g, "delete_job", note=None if i == 0 else "repeat", JobName=name)


def scenario(rec: Recorder) -> None:
    g, s3 = client("glue"), client("s3")
    bucket = create_bucket("probe-glue")
    rec.defer(lambda: empty_and_delete_bucket(bucket))
    s3.put_object(Bucket=bucket, Key="data/scores/part-0.csv", Body=CSV.encode())
    s3.put_object(Bucket=bucket, Key="data/crawl/part-0.csv", Body=CSV.encode())
    s3.put_object(Bucket=bucket, Key="data/spark_src/part-0.csv", Body=CSV_NO_HEADER.encode())
    s3.put_object(Bucket=bucket, Key="scripts/job.py", Body=JOB_SCRIPT.encode())
    s3.put_object(Bucket=bucket, Key="scripts/spark_job.py", Body=SPARK_SCRIPT.encode())
    role_name, role_arn = create_role("probe-glue", "glue.amazonaws.com", ["s3:*", "glue:*", "logs:*"])
    rec.defer(lambda: delete_role(role_name))
    noperm_name, noperm_arn = create_role("probe-glue-noperm", "glue.amazonaws.com", ["logs:*"])
    rec.defer(lambda: delete_role(noperm_name))
    db = f"probe_{short_id()}"

    _catalog(rec, g, db, bucket)
    _crawler(rec, g, db, bucket, role_arn)
    _jobs(rec, g, s3, bucket, role_arn, noperm_arn, db)
    rec.call(g, "delete_table", DatabaseName=db, Name="scores")
    rec.call(g, "delete_database", Name=db)


def run() -> dict:
    return run_scenario("glue", scenario)
