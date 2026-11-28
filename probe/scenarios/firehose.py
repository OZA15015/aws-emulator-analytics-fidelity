"""Amazon Data Firehose：S3 への配信を、設定を変えた 6 本の配信ストリームで確かめる。

| 名前 | 設定 | 確かめること |
|---|---|---|
| direct | Direct PUT、無圧縮、バッファ 60 秒 | 届くか、キーの形、届くまでの時間 |
| gzip | CompressionFormat=GZIP | 届いたオブジェクトを gunzip できるか |
| dynamic | 動的パーティショニング（JQ で team を取り出す） | team=a/ と team=b/ に分かれるか |
| parquet | レコード形式の変換（JSON → Parquet、スキーマは Glue） | Parquet として読めて、件数が合うか |
| fromks | Kinesis Data Streams をソースにする | Kinesis に書いたレコードが届くか |
| noperm | S3 への権限がないロール | 配信されないこと（本物でも配信されない） |

バッファ時間の待ちが長いので、6 本をまとめて作り、まとめて送り、まとめて到着を待つ。
"""
from __future__ import annotations

import gzip
import io
import json
import re
import time

from ..core import Recorder, client, run_scenario, short_id, timeout_for, REGION
from ..setup_common import create_bucket, empty_and_delete_bucket, create_role, delete_role

BUFFER_SECONDS = 60


def _records(tag: str, n: int = 10) -> list[dict]:
    return [{"Data": (json.dumps({"id": i, "team": "ab"[i % 2], "tag": tag}) + "\n").encode()} for i in range(n)]


def _list(s3, bucket: str, prefix: str) -> list[str]:
    return [o["Key"] for o in s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", [])]


def _body(s3, bucket: str, key: str) -> bytes:
    return s3.get_object(Bucket=bucket, Key=key)["Body"].read()


def scenario(rec: Recorder) -> None:
    fh, k, s3, g = client("firehose"), client("kinesis"), client("s3"), client("glue")
    bucket = create_bucket("probe-firehose")
    rec.defer(lambda: empty_and_delete_bucket(bucket))
    role_name, role_arn = create_role(
        "probe-firehose", "firehose.amazonaws.com",
        ["s3:*", "glue:GetTable", "glue:GetTableVersion", "glue:GetTableVersions",
         "kinesis:DescribeStream", "kinesis:GetShardIterator", "kinesis:GetRecords", "kinesis:ListShards"])
    rec.defer(lambda: delete_role(role_name))
    noperm_name, noperm_arn = create_role("probe-firehose-noperm", "firehose.amazonaws.com", None)
    rec.defer(lambda: delete_role(noperm_name))

    # Parquet 変換のスキーマにする Glue テーブル
    db = f"probe_fh_{short_id()}"
    g.create_database(DatabaseInput={"Name": db})
    rec.defer(lambda: g.delete_database(Name=db))
    g.create_table(DatabaseName=db, TableInput={
        "Name": "events",
        "StorageDescriptor": {
            "Columns": [{"Name": "id", "Type": "int"}, {"Name": "team", "Type": "string"}, {"Name": "tag", "Type": "string"}],
            "Location": f"s3://{bucket}/parquet/",
            "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"}}})

    # Kinesis ソース用のストリーム
    stream = f"probe-src-{short_id()}"
    k.create_stream(StreamName=stream, ShardCount=1)
    rec.defer(lambda: k.delete_stream(StreamName=stream))
    rec.wait_for("source", lambda: (k.describe_stream_summary(StreamName=stream)["StreamDescriptionSummary"]["StreamStatus"] == "ACTIVE", ""),
                 timeout_for(120))
    stream_arn = k.describe_stream_summary(StreamName=stream)["StreamDescriptionSummary"]["StreamARN"]

    def s3conf(prefix: str, role: str = role_arn, size_mb: int = 1, **extra) -> dict:
        return {"RoleARN": role, "BucketARN": f"arn:aws:s3:::{bucket}", "Prefix": prefix, "ErrorOutputPrefix": "errors/",
                "BufferingHints": {"IntervalInSeconds": BUFFER_SECONDS, "SizeInMBs": size_mb},
                "CompressionFormat": "UNCOMPRESSED", **extra}

    sid = short_id()
    streams: dict[str, dict] = {
        "direct": {"DeliveryStreamType": "DirectPut", "ExtendedS3DestinationConfiguration": s3conf("direct/")},
        "gzip": {"DeliveryStreamType": "DirectPut",
                 "ExtendedS3DestinationConfiguration": s3conf("gzip/", CompressionFormat="GZIP")},
        # 動的パーティショニングと形式変換は、本物ではバッファサイズ 64MB 以上が必要
        "dynamic": {"DeliveryStreamType": "DirectPut", "ExtendedS3DestinationConfiguration": s3conf(
            "dynamic/team=!{partitionKeyFromQuery:team}/", size_mb=64,
            ErrorOutputPrefix="errors/!{firehose:error-output-type}/",
            DynamicPartitioningConfiguration={"Enabled": True},
            ProcessingConfiguration={"Enabled": True, "Processors": [{"Type": "MetadataExtraction", "Parameters": [
                {"ParameterName": "MetadataExtractionQuery", "ParameterValue": "{team:.team}"},
                {"ParameterName": "JsonParsingEngine", "ParameterValue": "JQ-1.6"}]}]})},
        "parquet": {"DeliveryStreamType": "DirectPut", "ExtendedS3DestinationConfiguration": s3conf(
            "parquet/", size_mb=64,
            DataFormatConversionConfiguration={
                "Enabled": True,
                "InputFormatConfiguration": {"Deserializer": {"OpenXJsonSerDe": {}}},
                "OutputFormatConfiguration": {"Serializer": {"ParquetSerDe": {}}},
                "SchemaConfiguration": {"RoleARN": role_arn, "DatabaseName": db, "TableName": "events",
                                        "Region": REGION, "VersionId": "LATEST"}})},
        "fromks": {"DeliveryStreamType": "KinesisStreamAsSource",
                   "KinesisStreamSourceConfiguration": {"KinesisStreamARN": stream_arn, "RoleARN": role_arn},
                   "ExtendedS3DestinationConfiguration": s3conf("fromks/")},
        "noperm": {"DeliveryStreamType": "DirectPut", "ExtendedS3DestinationConfiguration": s3conf("noperm/", role=noperm_arn)},
    }
    names = {key: f"probe-{key}-{sid}" for key in streams}

    rec.call(fh, "describe_delivery_stream", note="存在しない配信ストリーム", expect_error=True,
             DeliveryStreamName=f"missing-{short_id()}")

    # 1) まとめて作る
    created: list[str] = []
    for key, conf in streams.items():
        if rec.call(fh, "create_delivery_stream", note=key, DeliveryStreamName=names[key], **conf):
            created.append(key)
            # 最後に明示的に消すので、ここは消し損ねたときの保険（削除中・削除済みなら何もしない）
            rec.defer(lambda n=names[key]: fh.delete_delivery_stream(DeliveryStreamName=n),
                      ignore=("ResourceInUseException", "ResourceNotFoundException"))
        else:
            last = rec.calls[-1]
            rec.check(f"{key}：配信ストリームを作れる", False, f"{last.status} {last.error_code}")

    def all_active():
        states = {key: fh.describe_delivery_stream(DeliveryStreamName=names[key])["DeliveryStreamDescription"]["DeliveryStreamStatus"]
                  for key in created}
        return all(v == "ACTIVE" for v in states.values()), str(states)

    ok, detail = rec.wait_for("ACTIVE", all_active, timeout_for(420), interval=5)
    rec.check("CreateDeliveryStream のあと全部 ACTIVE になる", ok, "" if ok else detail)

    # 作成直後（CREATING）の PutRecord は本物では拒否される。ACTIVE になったあとで送る
    # 2) まとめて送る
    sent_at: dict[str, float] = {}
    for key in created:
        if key == "fromks":
            for i in range(20):
                k.put_record(StreamName=stream, Data=(json.dumps({"id": i, "team": "a", "tag": "via-kinesis"}) + "\n").encode(),
                             PartitionKey=str(i))
            sent_at[key] = time.monotonic()
            # Kinesis ソースの配信ストリームには直接 PutRecord できない
            rec.call(fh, "put_record", note="Kinesis ソースに直接 PUT", expect_error=True,
                     DeliveryStreamName=names[key], Record={"Data": b"x\n"})
            continue
        if key == "direct":
            rec.call(fh, "put_record", DeliveryStreamName=names[key], Record=_records("single", 1)[0])
        r = rec.call(fh, "put_record_batch", note=None if key == "direct" else "repeat",
                     DeliveryStreamName=names[key], Records=_records(key))
        sent_at[key] = time.monotonic()
        if key == "direct" and r:
            rec.check("PutRecordBatch の FailedPutCount が 0", r.get("FailedPutCount") == 0, str(r.get("FailedPutCount")))

    # 3) まとめて到着を待つ（noperm は「届かない」ことを確かめるので、待ち時間いっぱいまで見る）
    arrived: dict[str, float] = {}
    deadline = time.monotonic() + timeout_for(300, BUFFER_SECONDS + 60)
    expecting = [key for key in sent_at if key != "noperm"]
    while time.monotonic() < deadline:
        for key in sent_at:
            if key not in arrived and _list(s3, bucket, f"{key}/"):
                arrived[key] = time.monotonic() - sent_at[key]
        # 動的パーティショニングはパーティションごとに別々に配信されるので、team=a と team=b の両方がそろうまで待つ
        dyn_ok = "dynamic" not in sent_at or {"team=a", "team=b"} <= {
            m.group(1) for x in _list(s3, bucket, "dynamic/") if (m := re.match(r"dynamic/(team=[^/]+)/", x))}
        if all(key in arrived for key in expecting) and dyn_ok and time.monotonic() > max(sent_at.values()) + BUFFER_SECONDS + 45:
            break
        time.sleep(5)

    def delivered(key: str) -> list[str] | None:
        if key not in sent_at:
            return None
        keys = _list(s3, bucket, f"{key}/")
        rec.check(f"{key}：S3 にオブジェクトが届く", bool(keys), f"{len(keys)} 個、{arrived.get(key, 0):.0f} 秒後" if keys else "届かない")
        return keys or None

    # direct
    if (keys := delivered("direct")):
        rec.check("direct：キーが <プレフィックス>YYYY/MM/DD/HH/ の形", bool(re.match(r"direct/\d{4}/\d{2}/\d{2}/\d{2}/", keys[0])), keys[0][:60])
        body = b"".join(_body(s3, bucket, x) for x in keys).decode()
        rec.check("direct：送った 11 件がそのまま届く", body.count("\n") == 11, f"{body.count(chr(10))} 行", silent=True)
        rec.check(f"direct：バッファ時間（{BUFFER_SECONDS} 秒）より前には届かない", arrived["direct"] >= BUFFER_SECONDS - 10,
                  f"{arrived['direct']:.0f} 秒後", silent=True)
    # gzip
    if (keys := delivered("gzip")):
        try:
            text = b"".join(gzip.decompress(_body(s3, bucket, x)) for x in keys).decode()
            rec.check("gzip：gunzip すると送った 10 件になる", text.count("\n") == 10, f"{text.count(chr(10))} 行", silent=True)
        except OSError as e:
            rec.check("gzip：gunzip すると送った 10 件になる", False, f"gzip ではない: {e}", silent=True)
    # dynamic
    if (keys := delivered("dynamic")):
        parts = sorted({m.group(1) for x in keys if (m := re.match(r"dynamic/(team=[^/]+)/", x))})
        rec.check("dynamic：team=a/ と team=b/ に分かれる", parts == ["team=a", "team=b"], ",".join(parts) or keys[0][:60], silent=True)
        a_rows = b"".join(_body(s3, bucket, x) for x in keys if x.startswith("dynamic/team=a/")).decode().count("\n")
        rec.check("dynamic：team=a/ に team=a の 5 件だけが入る", a_rows == 5, f"{a_rows} 行", silent=True)
    # parquet
    if (keys := delivered("parquet")):
        try:
            import pyarrow.parquet as pq
            tables = [pq.read_table(io.BytesIO(_body(s3, bucket, x))) for x in keys]
            rows = sum(t.num_rows for t in tables)
            cols = tables[0].schema.names
            rec.check("parquet：Parquet として読めて 10 件ある", rows == 10, f"{rows} 行", silent=True)
            rec.check("parquet：列が Glue のスキーマ（id, team, tag）どおり", cols == ["id", "team", "tag"], ",".join(cols), silent=True)
        except Exception as e:  # noqa: BLE001
            rec.check("parquet：Parquet として読めて 10 件ある", False, f"{type(e).__name__}: {str(e)[:80]}", silent=True)
    # fromks
    if (keys := delivered("fromks")):
        body = b"".join(_body(s3, bucket, x) for x in keys).decode()
        rec.check("fromks：Kinesis に書いた 20 件が届く", body.count("via-kinesis") == 20, f"{body.count('via-kinesis')} 件", silent=True)
    # noperm：権限がないので届かないのが正しい
    if "noperm" in sent_at:
        keys = _list(s3, bucket, "noperm/")
        waited = time.monotonic() - sent_at["noperm"]
        rec.check("noperm：S3 権限のないロールでは配信されない", not keys,
                  f"{waited:.0f} 秒待って {len(keys)} 個" + ("（権限がないのに届いた）" if keys else ""), silent=True)

    # その他の管理 API
    if "direct" in created:
        rec.call(fh, "list_delivery_streams")
        rec.call(fh, "tag_delivery_stream", DeliveryStreamName=names["direct"], Tags=[{"Key": "probe", "Value": "true"}])
        rec.call(fh, "list_tags_for_delivery_stream", DeliveryStreamName=names["direct"])
        d = rec.call(fh, "describe_delivery_stream", DeliveryStreamName=names["direct"])
        if d:
            desc = d["DeliveryStreamDescription"]
            dest = desc["Destinations"][0]
            rec.call(fh, "update_destination", DeliveryStreamName=names["direct"], CurrentDeliveryStreamVersionId=desc["VersionId"],
                     DestinationId=dest["DestinationId"],
                     ExtendedS3DestinationUpdate={"BufferingHints": {"IntervalInSeconds": 120, "SizeInMBs": 2}})
        rec.call(fh, "start_delivery_stream_encryption", DeliveryStreamName=names["direct"],
                 DeliveryStreamEncryptionConfigurationInput={"KeyType": "AWS_OWNED_CMK"})
    for i, key in enumerate(created):
        rec.call(fh, "delete_delivery_stream", note=None if i == 0 else "repeat", DeliveryStreamName=names[key])


def run() -> dict:
    return run_scenario("firehose", scenario)
