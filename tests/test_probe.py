"""プローブ自身の単体テスト（AWS にもエミュレータにもつながない）。

  python -m pytest tests
"""
from probe.compare import (AWS_ONLY_OK, DIFF, EMU_ONLY_OK, ERR_DIFF, ERR_EXPECTED, ERR_MISSING, LOUD, NI, OK, PASS,
                           RESPONDED, SILENT, collapse_calls, mark, tally, verdict)
from probe.core import ERROR, Recorder, key_shape, run_scenario
from probe.scenarios.kinesis import shard_for


def call(status=200, code=None, shape=(), expect_error=False, **kw):
    return {"op": "x", "status": status, "error_code": code, "error_message": "", "shape": list(shape),
            "note": None, "expect_error": expect_error, **kw}


def test_key_shape_ignores_values_and_metadata():
    resp = {"ResponseMetadata": {"RequestId": "1"}, "Stream": {"Name": "a", "Shards": [{"Id": 1}, {"Id": 2}]}}
    assert sorted(key_shape(resp)) == ["Stream", "Stream.Name", "Stream.Shards", "Stream.Shards[].Id"]


def test_verdict_against_real_aws():
    assert verdict(call(501, "NotImplemented"), call(), True)[0] == NI
    assert verdict(call(shape=["A"]), call(shape=["A"]), True)[0] == OK
    v, detail = verdict(call(shape=["A"]), call(shape=["A", "B"]), True)
    assert v == DIFF and "足りない: B" in detail
    assert verdict(call(400, "NotFound"), call(400, "NotFound"), True)[0] == OK
    assert verdict(call(400, "Validation"), call(404, "NotFound"), True)[0] == ERR_DIFF
    assert verdict(call(), call(400, "AccessDenied"), True)[0] == EMU_ONLY_OK
    assert verdict(call(400, "Validation"), call(), True)[0] == AWS_ONLY_OK


def test_verdict_without_real_aws():
    assert verdict(call(), None, False)[0] == RESPONDED
    assert verdict(call(400, "NotFound", expect_error=True), None, False)[0] == ERR_EXPECTED
    assert verdict(call(expect_error=True), None, False)[0] == ERR_MISSING


def test_collapse_counts_repeats_that_changed():
    res = {"calls": [dict(call(), note=None), dict(call(), note="repeat"), dict(call(500, "Oops"), note="repeat")]}
    row = collapse_calls(res)[("x", None)]
    assert (row["calls"], row["flaky"]) == (3, 1)


def test_check_sql_separates_loud_and_silent_failures():
    rec = Recorder("t")
    rec.check_sql("同じ結果", "SUCCEEDED", [["1"]], [["1"]], "SUCCEEDED")
    rec.check_sql("エラーで落ちた", "FAILED", None, [["1"]], "SUCCEEDED", "no such function")
    rec.check_sql("成功したが結果が違う", "SUCCEEDED", [["2"]], [["1"]], "SUCCEEDED")
    rec.check_sql("エラーになるはずが成功", "SUCCEEDED", [[None]], ERROR, "SUCCEEDED")
    rec.check_sql("エラーになるはずでエラー", "FAILED", None, ERROR, "SUCCEEDED")
    rec.check_sql("投げられなかった", None, None, [["1"]], "SUCCEEDED")
    marks = [mark(c.__dict__) for c in rec.checks]
    assert marks == [PASS, LOUD, SILENT, SILENT, PASS, "—"]
    assert tally(rec.to_dict()) | {"calls": 0, "ni": 0} == {
        "calls": 0, "ni": 0, "checks": 6, "passed": 2, "loud": 1, "silent": 2, "skipped": 1}


def test_cleanups_run_in_reverse_even_when_scenario_crashes():
    order = []

    def body(rec):
        rec.defer(lambda: order.append("bucket"))
        rec.defer(lambda: order.append("stream"))
        raise RuntimeError("boom")

    out = run_scenario("t", body)
    assert order == ["stream", "bucket"]
    assert out["crashed"].startswith("RuntimeError: boom")


def test_shard_for_matches_md5_hash_range():
    half = 2**127
    shards = [{"ShardId": "s0", "HashKeyRange": {"StartingHashKey": "0", "EndingHashKey": str(half - 1)}},
              {"ShardId": "s1", "HashKeyRange": {"StartingHashKey": str(half), "EndingHashKey": str(2**128 - 1)}}]
    # md5("a") = 0cc1...（先頭ビット 0）→ s0、md5("b") = 92eb...（先頭ビット 1）→ s1
    assert shard_for("a", shards) == "s0"
    assert shard_for("b", shards) == "s1"
