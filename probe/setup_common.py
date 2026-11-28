"""シナリオの前後で使う S3 バケットと IAM ロールの作成・削除。エミュレータと本物で同じコードを使う。"""
from __future__ import annotations

import json

from botocore.exceptions import ClientError

from .core import client, short_id, iam_wait, REGION


def create_bucket(prefix: str) -> str:
    s3 = client("s3")
    name = f"{prefix}-{short_id()}"
    if REGION == "us-east-1":
        s3.create_bucket(Bucket=name)  # us-east-1 は LocationConstraint を付けない
    else:
        s3.create_bucket(Bucket=name, CreateBucketConfiguration={"LocationConstraint": REGION})
    return name


def empty_and_delete_bucket(name: str) -> None:
    s3 = client("s3")
    try:
        token = None
        while True:
            kw = {"Bucket": name, **({"ContinuationToken": token} if token else {})}
            resp = s3.list_objects_v2(**kw)
            objs = [{"Key": o["Key"]} for o in resp.get("Contents", [])]
            if objs:
                s3.delete_objects(Bucket=name, Delete={"Objects": objs})
            if not resp.get("IsTruncated"):
                break
            token = resp["NextContinuationToken"]
        s3.delete_bucket(Bucket=name)
    except ClientError:
        pass


def create_role(name_prefix: str, service_principal: str, actions: list[str] | None, resources: list[str] | None = None) -> tuple[str, str]:
    """サービス用のロールを作る。戻り値は (ロール名, ARN)。actions が None なら権限なしのロールにする。"""
    iam = client("iam")
    name = f"{name_prefix}-{short_id()}"
    trust = {
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Principal": {"Service": service_principal}, "Action": "sts:AssumeRole"}],
    }
    arn = iam.create_role(RoleName=name, AssumeRolePolicyDocument=json.dumps(trust))["Role"]["Arn"]
    if actions:
        policy = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": actions, "Resource": resources or ["*"]}]}
        iam.put_role_policy(RoleName=name, PolicyName="probe", PolicyDocument=json.dumps(policy))
    iam_wait()
    return name, arn


def delete_role(name: str) -> None:
    iam = client("iam")
    try:
        iam.delete_role_policy(RoleName=name, PolicyName="probe")
    except ClientError:
        pass
    try:
        iam.delete_role(RoleName=name)
    except ClientError:
        pass


def account_id() -> str:
    return client("sts").get_caller_identity()["Account"]


__all__ = ["create_bucket", "empty_and_delete_bucket", "create_role", "delete_role", "account_id", "REGION"]
