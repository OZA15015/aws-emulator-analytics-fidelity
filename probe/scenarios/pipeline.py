"""サービスをつないだ通しの確認：Kinesis → Firehose → S3 → Glue（クローラ）→ Athena。

1 つずつの API が動いても、つないだときに最後まで通るとは限らない。よくある取り込みの形を 2 通り流す。

- JSON の経路：Firehose が JSON のまま `json/dt=YYYY-MM-DD/` に置く → クローラがテーブルを作る → Athena で数える
- Parquet の経路：Firehose が Parquet に変換して `parquet/` に置く → Glue のテーブル（変換のスキーマと同じもの）を Athena で数える
"""
from __future__ import annotations

import json
import time

from ..core import Recorder, client, run_scenario, short_id, timeout_for, REGION
from ..setup_common import create_bucket, empty_and_delete_bucket, create_role, delete_role
from .athena import Runner

N = 30


def scenario(rec: Recorder) -> None:
    k, fh, s3, g, ath = client("kinesis"), client("firehose"), client("s3"), client("glue"), client("athena")
    sid = short_id()
    bucket = create_bucket("probe-pipeline")
    rec.defer(lambda: empty_and_delete_bucket(bucket))
    fh_role, fh_role_arn = create_role(
        "probe-pipe-fh", "firehose.amazonaws.com",
        ["s3:*", "glue:GetTable", "glue:GetTableVersion", "glue:GetTableVersions",
         "kinesis:DescribeStream", "kinesis:GetShardIterator", "kinesis:GetRecords", "kinesis:ListShards"])
    rec.defer(lambda: delete_role(fh_role))
    glue_role, glue_role_arn = create_role("probe-pipe-glue", "glue.amazonaws.com", ["s3:*", "glue:*", "logs:*"])
    rec.defer(lambda: delete_role(glue_role))

    db = f"probe_pipe_{sid}"
    g.create_database(DatabaseInput={"Name": db})
    rec.defer(lambda: g.delete_database(Name=db))
    g.create_table(DatabaseName=db, TableInput={
        "Name": "events_parquet", "TableType": "EXTERNAL_TABLE", "Parameters": {"classification": "parquet"},
        "StorageDescriptor": {
            "Columns": [{"Name": "id", "Type": "int"}, {"Name": "team", "Type": "string"}],
            "Location": f"s3://{bucket}/parquet/",
            "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"}}})

    stream = f"probe-pipe-{sid}"
    rec.call(k, "create_stream", StreamName=stream, ShardCount=2)
    rec.defer(lambda: k.delete_stream(StreamName=stream))
    rec.wait_for("stream", lambda: (k.describe_stream_summary(StreamName=stream)["StreamDescriptionSummary"]["StreamStatus"] == "ACTIVE", ""),
                 timeout_for(120))
    stream_arn = k.describe_stream_summary(StreamName=stream)["StreamDescriptionSummary"]["StreamARN"]

    base = {"RoleARN": fh_role_arn, "BucketARN": f"arn:aws:s3:::{bucket}", "CompressionFormat": "UNCOMPRESSED",
            "ErrorOutputPrefix": "errors/!{firehose:error-output-type}/"}
    source = {"KinesisStreamARN": stream_arn, "RoleARN": fh_role_arn}
    confs = {
        "json": dict(base, Prefix="json/dt=!{timestamp:yyyy-MM-dd}/", BufferingHints={"IntervalInSeconds": 60, "SizeInMBs": 1}),
        "parquet": dict(base, Prefix="parquet/", BufferingHints={"IntervalInSeconds": 60, "SizeInMBs": 64},
                        DataFormatConversionConfiguration={
                            "Enabled": True,
                            "InputFormatConfiguration": {"Deserializer": {"OpenXJsonSerDe": {}}},
                            "OutputFormatConfiguration": {"Serializer": {"ParquetSerDe": {}}},
                            "SchemaConfiguration": {"RoleARN": fh_role_arn, "DatabaseName": db, "TableName": "events_parquet",
                                                    "Region": REGION, "VersionId": "LATEST"}}),
    }
    names = {key: f"probe-pipe-{key}-{sid}" for key in confs}
    for key, conf in confs.items():
        if rec.call(fh, "create_delivery_stream", note=key, DeliveryStreamName=names[key],
                    DeliveryStreamType="KinesisStreamAsSource", KinesisStreamSourceConfiguration=source,
                    ExtendedS3DestinationConfiguration=conf):
            rec.defer(lambda n=names[key]: fh.delete_delivery_stream(DeliveryStreamName=n))

    def active():
        st = [fh.describe_delivery_stream(DeliveryStreamName=n)["DeliveryStreamDescription"]["DeliveryStreamStatus"] for n in names.values()]
        return all(s == "ACTIVE" for s in st), str(st)

    ok, detail = rec.wait_for("firehose", active, timeout_for(420), interval=5)
    if not ok:
        rec.check("取り込み：配信ストリームが ACTIVE になる", False, detail)
        return

    # 1) Kinesis に書く（1 回の Kinesis への書き込みが、2 本の Firehose に流れる）
    r = rec.call(k, "put_records", StreamName=stream, Records=[
        {"Data": (json.dumps({"id": i, "team": "ab"[i % 2]}) + "\n").encode(), "PartitionKey": f"k{i}"} for i in range(N)])
    rec.check(f"取り込み：Kinesis に {N} 件書ける", bool(r) and r["FailedRecordCount"] == 0, "")

    # 2) S3 に届くのを待つ
    def landed():
        got = {key: len(s3.list_objects_v2(Bucket=bucket, Prefix=f"{key}/").get("Contents", [])) for key in confs}
        return all(got.values()), str(got)

    ok, detail = rec.wait_for("delivery", landed, timeout_for(300, 150), interval=5)
    time.sleep(timeout_for(30, 3))  # 2 シャード分が別々のオブジェクトで届くことがあるので少し待つ
    json_keys = [o["Key"] for o in s3.list_objects_v2(Bucket=bucket, Prefix="json/").get("Contents", [])]
    lines = sum(s3.get_object(Bucket=bucket, Key=x)["Body"].read().count(b"\n") for x in json_keys)
    rec.check(f"取り込み：JSON の経路で {N} 件が dt=YYYY-MM-DD/ の下に届く",
              lines == N and all(x.startswith("json/dt=20") for x in json_keys), f"{lines} 件 / {len(json_keys)} 個", silent=bool(json_keys))
    pq_keys = [o["Key"] for o in s3.list_objects_v2(Bucket=bucket, Prefix="parquet/").get("Contents", [])]
    rec.check("取り込み：Parquet の経路でオブジェクトが届く", bool(pq_keys), f"{len(pq_keys)} 個")

    # 3) クローラで JSON のテーブルを作る
    crawler = f"probe-pipe-{sid}"
    table_ok = False
    if rec.call(g, "create_crawler", Name=crawler, Role=glue_role_arn, DatabaseName=db,
                Targets={"S3Targets": [{"Path": f"s3://{bucket}/json/"}]}):
        rec.defer(lambda: g.delete_crawler(Name=crawler))
        if rec.call(g, "start_crawler", Name=crawler):
            def crawled():
                c = g.get_crawler(Name=crawler)["Crawler"]
                return c["State"] == "READY" and c.get("LastCrawl", {}).get("Status") is not None, c["State"]

            rec.wait_for("crawler", crawled, timeout_for(600), interval=10)
            tables = {t["Name"]: t for t in g.get_tables(DatabaseName=db)["TableList"]}
            t = tables.get("json")
            pkeys = [p["Name"] for p in (t or {}).get("PartitionKeys", [])]
            cols = [c["Name"] for c in (t or {}).get("StorageDescriptor", {}).get("Columns", [])]
            table_ok = bool(t)
            rec.check("カタログ：クローラが json テーブルを作り、dt をパーティションキーにする",
                      bool(t) and pkeys == ["dt"] and cols == ["id", "team"],
                      f"列 {cols} / パーティションキー {pkeys}" if t else f"テーブル {sorted(tables)}", silent=bool(t))
            if t:
                n = len(g.get_partitions(DatabaseName=db, TableName="json").get("Partitions", [])) if _can_list(g, db) else -1
                rec.check("カタログ：クローラが今日のパーティションを 1 つ登録する", n == 1, f"{n} 個" if n >= 0 else "GetPartitions が使えない",
                          silent=n >= 0)

    # 4) Athena で数える
    wg = f"probe-pipe-{sid}"
    ath.create_work_group(Name=wg, Configuration={"ResultConfiguration": {"OutputLocation": f"s3://{bucket}/results/"}})
    rec.defer(lambda: ath.delete_work_group(WorkGroup=wg, RecursiveDeleteOption=True), ignore=("NotImplemented",))
    q = Runner(rec, ath, wg, db)
    if table_ok:
        q.check(f"クエリ：JSON の経路を Athena で数えると {N} 件", "SELECT count(*) FROM json", [[str(N)]])
        q.check("クエリ：JSON の経路を team で集計できる", "SELECT team, count(*) FROM json GROUP BY team ORDER BY team",
                [["a", str(N // 2)], ["b", str(N // 2)]])
    else:
        rec.check(f"クエリ：JSON の経路を Athena で数えると {N} 件", None, "クローラがテーブルを作らなかった")
    q.check(f"クエリ：Parquet の経路を Athena で数えると {N} 件", "SELECT count(*) FROM events_parquet", [[str(N)]])


def _can_list(g, db: str) -> bool:
    try:
        g.get_partitions(DatabaseName=db, TableName="json")
        return True
    except Exception:  # noqa: BLE001
        return False


def run() -> dict:
    return run_scenario("pipeline", scenario)
