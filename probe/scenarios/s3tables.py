"""Amazon S3 Tables：テーブルバケット・名前空間・テーブルの管理 API と、Iceberg REST カタログ。

「動いたか」の確認：
- CreateTable で渡したスキーマが、GetTableMetadataLocation と Iceberg REST の loadTable で同じに見えるか
- Iceberg REST カタログの /v1/config と loadTable に答えるか
- PyIceberg で 1 行追記して、読み戻せるか（S3 Tables を使う一番ふつうの経路）
"""
from __future__ import annotations

import json
import os
import urllib.parse

import boto3
import urllib3
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest

from ..core import Recorder, client, run_scenario, short_id, TARGET, REGION
from ..setup_common import account_id


def _catalog_base() -> str:
    if TARGET == "aws":
        return f"https://s3tables.{REGION}.amazonaws.com/iceberg"
    return os.environ["AWS_ENDPOINT_URL"].rstrip("/") + "/iceberg"


def _signed_get(path: str) -> tuple[int, dict | str]:
    """Iceberg REST は boto3 の API ではないので、SigV4 で署名して直接呼ぶ。"""
    url = _catalog_base() + path
    creds = boto3.Session().get_credentials().get_frozen_credentials()
    req = AWSRequest(method="GET", url=url)
    SigV4Auth(creds, "s3tables", REGION).add_auth(req)
    http = urllib3.PoolManager(ca_certs=os.environ.get("AWS_CA_BUNDLE"))
    r = http.request("GET", url, headers=dict(req.headers.items()), timeout=15)
    try:
        return r.status, json.loads(r.data or b"{}")
    except json.JSONDecodeError:
        return r.status, r.data[:200].decode(errors="replace")


def _purge(st, arn: str) -> None:
    """テーブルバケットは、中のテーブルと名前空間を消してからでないと消せない。"""
    for tb in st.list_tables(tableBucketARN=arn).get("tables", []):
        st.delete_table(tableBucketARN=arn, namespace=tb["namespace"][0], name=tb["name"])
    for n in st.list_namespaces(tableBucketARN=arn).get("namespaces", []):
        st.delete_namespace(tableBucketARN=arn, namespace=n["namespace"][0])
    st.delete_table_bucket(tableBucketARN=arn)


def scenario(rec: Recorder) -> None:
    st = client("s3tables")
    bucket_name = f"probe-tb-{short_id()}"
    ns = "probe_ns"
    table = "events"

    rec.call(st, "get_table_bucket", note="存在しないテーブルバケット", expect_error=True,
             tableBucketARN=f"arn:aws:s3tables:{REGION}:{account_id()}:bucket/missing-{short_id()}")
    b = rec.call(st, "create_table_bucket", name=bucket_name)
    if not b:
        return
    arn = b["arn"]
    rec.defer(lambda: _purge(st, arn))
    rec.call(st, "get_table_bucket", tableBucketARN=arn)
    lb = rec.call(st, "list_table_buckets")
    if lb is not None:
        rec.check("ListTableBuckets に作ったバケットが出る", any(x["arn"] == arn for x in lb.get("tableBuckets", [])), "")

    rec.call(st, "create_namespace", tableBucketARN=arn, namespace=[ns])
    rec.call(st, "get_namespace", tableBucketARN=arn, namespace=ns)
    rec.call(st, "list_namespaces", tableBucketARN=arn)

    schema = {"fields": [{"name": "id", "type": "long", "required": True},
                         {"name": "event", "type": "string"},
                         {"name": "ts", "type": "timestamp"}]}
    rec.call(st, "create_table", tableBucketARN=arn, namespace=ns, name=table, format="ICEBERG",
                 metadata={"iceberg": {"schema": schema}})
    rec.call(st, "create_table", note="同じ名前でもう一度", expect_error=True, tableBucketARN=arn, namespace=ns, name=table, format="ICEBERG")
    rec.call(st, "get_table", tableBucketARN=arn, namespace=ns, name=table)
    lt = rec.call(st, "list_tables", tableBucketARN=arn)
    if lt is not None and lt.get("tables"):
        ca = lt["tables"][0].get("createdAt")
        rec.check("ListTables の createdAt が日時として読める", hasattr(ca, "year"), type(ca).__name__)
    ml = rec.call(st, "get_table_metadata_location", tableBucketARN=arn, namespace=ns, name=table)
    if ml:
        rec.check("metadataLocation が s3:// で始まる", str(ml.get("metadataLocation", "")).startswith("s3://"),
                  str(ml.get("metadataLocation")))

    # メンテナンス・暗号化・ポリシー
    rec.call(st, "get_table_bucket_maintenance_configuration", tableBucketARN=arn)
    rec.call(st, "put_table_bucket_maintenance_configuration", tableBucketARN=arn, type="icebergUnreferencedFileRemoval",
             value={"status": "enabled", "settings": {"icebergUnreferencedFileRemoval": {"unreferencedDays": 3, "nonCurrentDays": 10}}})
    rec.call(st, "get_table_maintenance_configuration", tableBucketARN=arn, namespace=ns, name=table)
    rec.call(st, "put_table_maintenance_configuration", tableBucketARN=arn, namespace=ns, name=table, type="icebergCompaction",
             value={"status": "enabled", "settings": {"icebergCompaction": {"targetFileSizeMB": 256}}})
    rec.call(st, "get_table_maintenance_job_status", tableBucketARN=arn, namespace=ns, name=table)
    rec.call(st, "get_table_bucket_encryption", tableBucketARN=arn)
    rec.call(st, "get_table_encryption", tableBucketARN=arn, namespace=ns, name=table)
    rec.call(st, "put_table_bucket_policy", tableBucketARN=arn, resourcePolicy=json.dumps({
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Deny", "Principal": "*", "Action": "s3tables:DeleteTable",
                       "Resource": f"{arn}/table/*", "Condition": {"Bool": {"aws:SecureTransport": "false"}}}]}))
    rec.call(st, "get_table_bucket_policy", tableBucketARN=arn)

    # Iceberg REST カタログ
    q = urllib.parse.quote(arn, safe="")
    status, body = _signed_get(f"/v1/config?warehouse={q}")
    rec.check("Iceberg REST: GET /v1/config に答える", status == 200, f"HTTP {status}")
    status, body = _signed_get(f"/v1/{q}/namespaces")
    rec.check("Iceberg REST: 名前空間の一覧に答える", status == 200, f"HTTP {status}")
    status, body = _signed_get(f"/v1/{q}/namespaces/{ns}/tables/{table}")
    rec.check("Iceberg REST: loadTable に答える", status == 200, f"HTTP {status}")
    if status == 200 and isinstance(body, dict):
        fields = [f["name"] for s in body.get("metadata", {}).get("schemas", []) for f in s.get("fields", [])]
        rec.check("Iceberg REST: loadTable のスキーマが CreateTable と同じ", fields == ["id", "event", "ts"], ",".join(fields), silent=True)

    # PyIceberg で追記して読み戻す
    try:
        import pyarrow as pa
        from pyiceberg.catalog import load_catalog

        props = {
            "type": "rest", "uri": _catalog_base(), "warehouse": arn,
            "rest.sigv4-enabled": "true", "rest.signing-name": "s3tables", "rest.signing-region": REGION,
            "client.region": REGION,
        }
        if TARGET != "aws":
            props["s3.endpoint"] = os.environ["AWS_ENDPOINT_URL"]
            # PyIceberg の REST クライアントは requests なので、エミュレータの証明書をここで信頼させる
            os.environ["REQUESTS_CA_BUNDLE"] = os.environ.get("AWS_CA_BUNDLE", "")
        cat = load_catalog("s3tables", **props)
        tbl = cat.load_table(f"{ns}.{table}")
        tbl.append(pa.table({"id": pa.array([1], pa.int64()), "event": ["probe"], "ts": pa.array([None], pa.timestamp("us"))},
                            schema=tbl.schema().as_arrow()))
        n = len(cat.load_table(f"{ns}.{table}").scan().to_arrow())
        rec.check("PyIceberg で追記して読み戻せる", n == 1, f"{n} 行", silent=True)
    except Exception as e:  # noqa: BLE001
        rec.check("PyIceberg で追記して読み戻せる", False, f"{type(e).__name__}: {str(e)[:150]}")

    rec.call(st, "rename_table", tableBucketARN=arn, namespace=ns, name=table, newName="events_renamed")
    rec.call(st, "delete_table", tableBucketARN=arn, namespace=ns, name="events_renamed")
    rec.call(st, "delete_namespace", tableBucketARN=arn, namespace=ns)
    rec.call(st, "delete_table_bucket_policy", tableBucketARN=arn)
    rec.call(st, "delete_table_bucket", tableBucketARN=arn)


def run() -> dict:
    return run_scenario("s3tables", scenario)
