"""SessionRouter のテスト。エミュレータで確かめる部分と、スタブで確かめる部分を分けている。

  aws-emulator --telemetry off &
  source scripts/env-emulator.sh
  python -m pytest examples -v

- エミュレータで確かめる：本当にシャードに入った結果（同じセッション → 同じシャード、順序、シャード分割をまたいだ行き先）
- スタブで確かめる：スロットリングで一部だけ失敗したときの再送。「このレコードだけ失敗させる」と
  決まった位置で失敗を起こしたいので、応答を自分で作れるスタブ（botocore の Stubber）のほうが向いている
"""
from __future__ import annotations

import os
import time
import uuid

import boto3
import pytest
from botocore.stub import Stubber

from session_router import SessionRouter

needs_emulator = pytest.mark.skipif(
    "127.0.0.1" not in os.environ.get("AWS_ENDPOINT_URL", ""), reason="AWS Emulator に向けて実行する（scripts/env-emulator.sh）")


@pytest.fixture
def stream():
    k = boto3.client("kinesis")
    name = f"example-{uuid.uuid4().hex[:8]}"
    k.create_stream(StreamName=name, ShardCount=4)
    k.get_waiter("stream_exists").wait(StreamName=name, WaiterConfig={"Delay": 1})
    yield k, name
    k.delete_stream(StreamName=name)


def read_all(k, name: str) -> dict[str, list[tuple[str, bytes]]]:
    """全シャードを先頭から読んで、セッションごとに (シャード, データ) を返す。"""
    out: dict[str, list[tuple[str, bytes]]] = {}
    for shard in k.list_shards(StreamName=name)["Shards"]:
        it = k.get_shard_iterator(StreamName=name, ShardId=shard["ShardId"], ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
        while it:
            resp = k.get_records(ShardIterator=it, Limit=1000)
            for r in resp["Records"]:
                out.setdefault(r["PartitionKey"], []).append((shard["ShardId"], r["Data"]))
            if not resp["Records"]:
                break
            it = resp.get("NextShardIterator")
    return out


@needs_emulator
def test_same_session_lands_on_one_shard_in_order(stream):
    k, name = stream
    events = [{"session": f"s{n % 50}", "data": f"{n // 50}".encode()} for n in range(500)]  # 50 セッション × 10 件
    assert SessionRouter(k, name).send(events) == 500

    got = read_all(k, name)
    assert len(got) == 50
    for session, rows in got.items():
        assert len({shard for shard, _ in rows}) == 1, f"{session} が複数のシャードに分かれた"
        assert [d for _, d in rows] == [str(i).encode() for i in range(10)], f"{session} の順序が崩れた"
    # 4 シャードに偏りすぎていないこと（キーの設計が悪いと 1 本に寄る）
    per_shard = {}
    for rows in got.values():
        per_shard[rows[0][0]] = per_shard.get(rows[0][0], 0) + 1
    assert len(per_shard) == 4 and max(per_shard.values()) <= 25, per_shard


@needs_emulator
def test_session_moves_to_exactly_one_child_after_resharding(stream):
    k, name = stream
    router = SessionRouter(k, name)
    router.send([{"session": "s1", "data": b"before"}])
    k.update_shard_count(StreamName=name, TargetShardCount=8, ScalingType="UNIFORM_SCALING")
    while k.describe_stream_summary(StreamName=name)["StreamDescriptionSummary"]["StreamStatus"] != "ACTIVE":
        time.sleep(0.5)
    router.send([{"session": "s1", "data": b"after"}])

    shards = {s["ShardId"]: s for s in k.list_shards(StreamName=name)["Shards"]}
    (before_shard, _), (after_shard, _) = read_all(k, name)["s1"]
    # 分割後のレコードは、分割前に入っていたシャードの「子」に入る。コンシューマは親を読み切ってから子に進めば順序を保てる
    assert shards[after_shard]["ParentShardId"] == before_shard


def test_throttled_head_blocks_only_its_own_session():
    """スタブ：1 回目に s1 の先頭だけがスロットリングされる。

    s1 は先頭（"1"）が書けるまで "2" を送らない。s2 は止まらずに進む。
    """
    k = boto3.client("kinesis", region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="x")
    events = [{"session": "s1", "data": b"1"}, {"session": "s2", "data": b"a"},
              {"session": "s1", "data": b"2"}, {"session": "s2", "data": b"b"}]
    throttled = {"ErrorCode": "ProvisionedThroughputExceededException", "ErrorMessage": "Rate exceeded"}

    def ok(n):
        return {"SequenceNumber": str(n), "ShardId": "shardId-000000000000"}

    def records(*pairs):
        return {"StreamName": "st", "Records": [{"Data": d, "PartitionKey": s} for s, d in pairs]}

    with Stubber(k) as stub:
        # 1 回目：各セッションの先頭（s1:"1", s2:"a"）。s1 だけ失敗
        stub.add_response("put_records", {"FailedRecordCount": 1, "Records": [throttled, ok(1)]}, records(("s1", b"1"), ("s2", b"a")))
        # 2 回目：s1 は "1" を送り直し、s2 は次の "b" に進む
        stub.add_response("put_records", {"Records": [ok(2), ok(3)]}, records(("s1", b"1"), ("s2", b"b")))
        # 3 回目：s1 の "2"
        stub.add_response("put_records", {"Records": [ok(4)]}, records(("s1", b"2")))
        assert SessionRouter(k, "st", backoff=0).send(events) == 4
        stub.assert_no_pending_responses()
