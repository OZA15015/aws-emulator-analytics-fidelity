"""IAM がどこまで評価されるか：権限のないロールを引き受けて、各サービスの API を呼ぶ。

AWS Emulator の公式の説明は「IAM ポリシーやリソースベースのポリシーは AWS のようには評価されない」。
「まったく評価されない」のか「一部は評価される」のかで、テストで確かめられる範囲が変わるので、実際に呼んで確かめる。

本物の AWS では、ここに並べた確認はすべて「拒否される」（✅）になる。
エミュレータで拒否されなかった API は、権限の不足をテストで見つけられない API ということになる。
"""
from __future__ import annotations

import json

import boto3
from botocore.exceptions import ClientError

from ..core import Recorder, _client_config, client, iam_wait, run_scenario, short_id
from ..setup_common import account_id, create_bucket, empty_and_delete_bucket, delete_role

DENIED = ("AccessDenied", "AccessDeniedException", "UnauthorizedOperation", "ForbiddenException", "UnauthorizedException")


def _attempt(session: boto3.Session, service: str, op: str, **params) -> tuple[bool, str]:
    """(拒否されたか, 補足) を返す。"""
    try:
        getattr(session.client(service, config=_client_config()), op)(**params)
        return False, "成功した"
    except ClientError as e:
        code = e.response["Error"]["Code"]
        return code in DENIED or e.response["ResponseMetadata"]["HTTPStatusCode"] == 403, code


def scenario(rec: Recorder) -> None:
    iam, sts, s3, k = client("iam"), client("sts"), client("s3"), client("kinesis")
    acct = account_id()
    sid = short_id()
    bucket = create_bucket("probe-iam")
    rec.defer(lambda: empty_and_delete_bucket(bucket))
    s3.put_object(Bucket=bucket, Key="data.txt", Body=b"probe")

    def make_role(suffix: str, principal: dict, policy: dict | None) -> str:
        name = f"probe-iam-{suffix}-{sid}"
        trust = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": principal, "Action": "sts:AssumeRole"}]}
        arn = iam.create_role(RoleName=name, AssumeRolePolicyDocument=json.dumps(trust))["Role"]["Arn"]
        rec.defer(lambda: delete_role(name))
        if policy:
            iam.put_role_policy(RoleName=name, PolicyName="probe", PolicyDocument=json.dumps(policy))
        return arn

    me = {"AWS": f"arn:aws:iam::{acct}:root"}
    none_arn = make_role("none", me, None)
    read_arn = make_role("read", me, {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": "s3:GetObject", "Resource": f"arn:aws:s3:::{bucket}/*"}]})
    untrusted_arn = make_role("untrusted", {"Service": "glue.amazonaws.com"}, None)
    iam_wait()

    def assume(arn: str) -> boto3.Session | None:
        r = rec.call(sts, "assume_role", note="repeat", RoleArn=arn, RoleSessionName="probe")
        if not r:
            return None
        c = r["Credentials"]
        return boto3.Session(aws_access_key_id=c["AccessKeyId"], aws_secret_access_key=c["SecretAccessKey"],
                             aws_session_token=c["SessionToken"])

    # 1) 信頼ポリシー
    r = rec.call(sts, "assume_role", note="信頼ポリシーで許可されていないロール", expect_error=True,
                 RoleArn=untrusted_arn, RoleSessionName="probe")
    rec.check("STS：信頼ポリシーで許可していないロールは引き受けられない", r is None,
              "引き受けられた" if r else rec.calls[-1].error_code, silent=True)

    # 2) 権限が 1 つもないロール
    none = assume(none_arn)
    if none is None:
        rec.check("権限のないロールを引き受けられる（以降の確認の前提）", False, f"{rec.calls[-1].status} {rec.calls[-1].error_code}")
        return
    stream = f"probe-iam-{sid}"
    rec.defer(lambda: k.delete_stream(StreamName=stream))  # 拒否されずに作られてしまった場合の片付け
    attempts = [
        ("S3：PutObject", "s3", "put_object", {"Bucket": bucket, "Key": "x.txt", "Body": b"x"}),
        ("S3：GetObject", "s3", "get_object", {"Bucket": bucket, "Key": "data.txt"}),
        ("S3：ListBuckets", "s3", "list_buckets", {}),
        ("Kinesis：ListStreams", "kinesis", "list_streams", {}),
        ("Kinesis：CreateStream", "kinesis", "create_stream", {"StreamName": stream, "ShardCount": 1}),
        ("Firehose：ListDeliveryStreams", "firehose", "list_delivery_streams", {}),
        ("Glue：GetDatabases", "glue", "get_databases", {}),
        ("Athena：ListWorkGroups", "athena", "list_work_groups", {}),
        ("S3 Tables：ListTableBuckets", "s3tables", "list_table_buckets", {}),
        ("EMR Serverless：ListApplications", "emr-serverless", "list_applications", {}),
        ("Redshift Data：ListStatements", "redshift-data", "list_statements", {}),
    ]
    for label, service, op, params in attempts:
        denied, detail = _attempt(none, service, op, **params)
        rec.check(f"権限なし → {label} が拒否される", denied, detail, silent=True)

    # 3) GetObject だけ許可したロール（許可と拒否の両方が効くか）
    reader = assume(read_arn)
    if reader:
        denied, detail = _attempt(reader, "s3", "get_object", Bucket=bucket, Key="data.txt")
        rec.check("GetObject だけ許可 → S3：GetObject は通る", not denied and detail == "成功した", detail)
        denied, detail = _attempt(reader, "s3", "put_object", Bucket=bucket, Key="y.txt", Body=b"y")
        rec.check("GetObject だけ許可 → S3：PutObject は拒否される", denied, detail, silent=True)

    # 4) リソースベースのポリシー：バケットポリシーの明示的な Deny は、管理者にも効く
    s3.put_bucket_policy(Bucket=bucket, Policy=json.dumps({"Version": "2012-10-17", "Statement": [
        {"Effect": "Deny", "Principal": "*", "Action": "s3:GetObject", "Resource": f"arn:aws:s3:::{bucket}/*"}]}))
    denied, detail = _attempt(boto3.Session(), "s3", "get_object", Bucket=bucket, Key="data.txt")
    rec.check("バケットポリシーの Deny → 管理者の S3：GetObject も拒否される", denied, detail, silent=True)
    s3.delete_bucket_policy(Bucket=bucket)


def run() -> dict:
    return run_scenario("iam", scenario)
