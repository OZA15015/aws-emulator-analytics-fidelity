"""EMR Serverless：アプリケーションの作成・起動、Spark ジョブの実行。

「動いたか」の確認：
- アプリケーションが CREATED → STARTED と進むか
- Spark ジョブが SUCCESS になり、スクリプトが S3 に書いた結果が残るか
"""
from __future__ import annotations

from ..core import Recorder, client, run_scenario, short_id, timeout_for
from ..setup_common import create_bucket, empty_and_delete_bucket, create_role, delete_role

SCRIPT = """
from pyspark.sql import SparkSession
import sys
spark = SparkSession.builder.getOrCreate()
df = spark.createDataFrame([(1, "a"), (2, "b"), (3, "a")], ["id", "team"])
df.groupBy("team").count().write.mode("overwrite").csv(sys.argv[1])
"""


def _force_delete(emr, app_id: str) -> None:
    """アプリケーションは止まっていないと消せない。"""
    import time
    if emr.get_application(applicationId=app_id)["application"]["state"] == "TERMINATED":
        return  # すでに消してある
    try:
        emr.stop_application(applicationId=app_id)
    except Exception:  # noqa: BLE001
        pass
    for _ in range(60):
        if emr.get_application(applicationId=app_id)["application"]["state"] in ("STOPPED", "CREATED", "TERMINATED"):
            break
        time.sleep(5)
    emr.delete_application(applicationId=app_id)


def scenario(rec: Recorder) -> None:
    emr = client("emr-serverless")
    s3 = client("s3")
    bucket = create_bucket("probe-emrs")
    rec.defer(lambda: empty_and_delete_bucket(bucket))
    s3.put_object(Bucket=bucket, Key="scripts/job.py", Body=SCRIPT.encode())
    role_name, role_arn = create_role("probe-emrs", "emr-serverless.amazonaws.com", ["s3:*", "glue:*", "logs:*"])
    rec.defer(lambda: delete_role(role_name))

    rec.call(emr, "get_application", note="存在しないアプリケーション", expect_error=True, applicationId="00missing00000")
    app = rec.call(emr, "create_application", name=f"probe-{short_id()}", releaseLabel="emr-7.9.0", type="SPARK",
                   autoStopConfiguration={"enabled": True, "idleTimeoutMinutes": 1})
    if not app:
        return
    app_id = app["applicationId"]
    rec.defer(lambda: _force_delete(emr, app_id))

    def state_is(*targets):
        def f():
            s = emr.get_application(applicationId=app_id)["application"]["state"]
            return s in targets, s
        return f

    ok, detail = rec.wait_for("created", state_is("CREATED"), timeout_for(180))
    rec.check("CreateApplication のあと CREATED になる", ok, detail)
    rec.call(emr, "get_application", applicationId=app_id)
    rec.call(emr, "list_applications")
    rec.call(emr, "update_application", applicationId=app_id,
             autoStopConfiguration={"enabled": True, "idleTimeoutMinutes": 2})
    if rec.call(emr, "start_application", applicationId=app_id):
        ok, detail = rec.wait_for("started", state_is("STARTED"), timeout_for(300))
        rec.check("StartApplication のあと STARTED になる", ok, detail)

    run_resp = rec.call(emr, "start_job_run", applicationId=app_id, executionRoleArn=role_arn, name="probe",
                        jobDriver={"sparkSubmit": {"entryPoint": f"s3://{bucket}/scripts/job.py",
                                                   "entryPointArguments": [f"s3://{bucket}/output/"],
                                                   "sparkSubmitParameters": "--conf spark.executor.instances=1"}})
    if run_resp:
        run_id = run_resp["jobRunId"]

        def done():
            jr = emr.get_job_run(applicationId=app_id, jobRunId=run_id)["jobRun"]
            s = jr["state"]
            return s in ("SUCCESS", "FAILED", "CANCELLED"), f"{s} {jr.get('stateDetails', '')[:100]}".strip()

        ok, state = rec.wait_for("job", done, timeout_for(900), interval=10)
        rec.call(emr, "get_job_run", applicationId=app_id, jobRunId=run_id)
        rec.check("Spark ジョブが SUCCESS になる", ok and state.startswith("SUCCESS"), state)
        out = s3.list_objects_v2(Bucket=bucket, Prefix="output/").get("Contents", [])
        rec.check("ジョブのスクリプトが S3 に結果を書く", bool(out), f"{len(out)} 個", silent=state.startswith("SUCCESS"))
        rec.call(emr, "list_job_runs", applicationId=app_id)
        rec.call(emr, "get_dashboard_for_job_run", applicationId=app_id, jobRunId=run_id)

    rec.call(emr, "tag_resource", resourceArn=app["arn"], tags={"probe": "true"})
    rec.call(emr, "list_tags_for_resource", resourceArn=app["arn"])
    if rec.call(emr, "stop_application", applicationId=app_id):
        rec.wait_for("stopped", state_is("STOPPED"), timeout_for(300))
    rec.call(emr, "delete_application", applicationId=app_id)


def run() -> dict:
    return run_scenario("emr-serverless", scenario)
