"""Amazon Athena：ワークグループ、Glue のテーブルへの SELECT、DDL、結果の取得。

「動いたか」の確認は 5 つのかたまりに分けている：
1. 基本：CSV への集計、結果ファイル、スキャン量の統計
2. ファイル形式とパーティション：JSON / Parquet、登録したパーティションだけを読むか、MSCK REPAIR
3. Trino の SQL の方言：関数・構文が使えるか（使えなければエラーになるので気づける）
4. 意味の違い：エラーにならず、本物と違う結果が返らないか（気づきにくいので一番危ない）
5. 書き込み：CTAS、Iceberg テーブル

期待値は Athena エンジン v3（Trino）の動き。本物で流せば、期待値そのものも確かめられる。
"""
from __future__ import annotations

import io

from ..core import ERROR, Recorder, client, run_scenario, short_id, timeout_for
from ..setup_common import create_bucket, empty_and_delete_bucket

ROWS = [(1, "alice", 90, "a"), (2, "bob", 75, "b"), (3, "carol", 82, "a"), (4, "dave", 60, "b"), (5, "erin", 95, "a")]
TEXT_IN = "org.apache.hadoop.mapred.TextInputFormat"
TEXT_OUT = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"


def _csv_sd(location: str, columns: list[tuple[str, str]]) -> dict:
    return {"Columns": [{"Name": n, "Type": t} for n, t in columns], "Location": location,
            "InputFormat": TEXT_IN, "OutputFormat": TEXT_OUT,
            "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                          "Parameters": {"field.delim": ","}}}


class Runner:
    """クエリを投げて、終わるまで待ち、結果を取る。API の呼び出しは Recorder に記録する。"""

    def __init__(self, rec: Recorder, ath, workgroup: str, database: str):
        self.rec, self.ath, self.wg, self.db = rec, ath, workgroup, database

    def run(self, sql: str, note: str | None = "repeat") -> tuple[str | None, list[list[str]] | None, dict]:
        """戻り値は (終了状態, 行, QueryExecution)。投げられなければ状態は StartQueryExecution のエラーコード。"""
        r = self.rec.call(self.ath, "start_query_execution", note=note, QueryString=sql, WorkGroup=self.wg,
                          QueryExecutionContext={"Database": self.db})
        if not r:
            last = self.rec.calls[-1]
            return f"StartQueryExecution で {last.error_code}", None, {"reason": last.error_message or ""}
        qid = r["QueryExecutionId"]

        def done():
            st = self.ath.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]["State"]
            return st in ("SUCCEEDED", "FAILED", "CANCELLED"), st

        _, state = self.rec.wait_for("query", done, timeout_for(180), interval=1)
        ex = self.rec.call(self.ath, "get_query_execution", note=note, QueryExecutionId=qid)
        execution = ex["QueryExecution"] if ex else {}
        execution["reason"] = execution.get("Status", {}).get("StateChangeReason", "")
        if state != "SUCCEEDED":
            return state, None, execution
        res = self.rec.call(self.ath, "get_query_results", note=note, QueryExecutionId=qid)
        if not res:
            return state, None, execution
        rows = [[c.get("VarCharValue") for c in row["Data"]] for row in res["ResultSet"]["Rows"]]
        execution["columns"] = res["ResultSet"]["ResultSetMetadata"]["ColumnInfo"]
        # SELECT の結果は先頭行が列名。DDL などは列名の行がない
        if execution.get("StatementType", "DML") == "DML" and rows and sql.lstrip().upper().startswith(("SELECT", "WITH")):
            rows = rows[1:]
        return state, rows, execution

    def check(self, name: str, sql: str, expected, note: str | None = "repeat") -> tuple[str | None, list | None, dict]:
        state, rows, ex = self.run(sql, note)
        self.rec.check_sql(name, state, rows, expected, "SUCCEEDED", ex.get("reason", ""))
        return state, rows, ex


def _setup_tables(g, s3, db: str, bucket: str) -> None:
    g.create_database(DatabaseInput={"Name": db})
    # CSV
    csv = "id,name,score,team\n" + "".join(f"{i},{n},{s},{t}\n" for i, n, s, t in ROWS)
    s3.put_object(Bucket=bucket, Key="data/scores/part-0.csv", Body=csv.encode())
    g.create_table(DatabaseName=db, TableInput={
        "Name": "scores", "TableType": "EXTERNAL_TABLE",
        "Parameters": {"classification": "csv", "skip.header.line.count": "1"},
        "StorageDescriptor": _csv_sd(f"s3://{bucket}/data/scores/", [("id", "int"), ("name", "string"), ("score", "int"), ("team", "string")])})
    # JSON
    s3.put_object(Bucket=bucket, Key="data/js/part-0.json", Body=b'{"id":1,"team":"a"}\n{"id":2,"team":"b"}\n')
    g.create_table(DatabaseName=db, TableInput={
        "Name": "js", "TableType": "EXTERNAL_TABLE", "Parameters": {"classification": "json"},
        "StorageDescriptor": {"Columns": [{"Name": "id", "Type": "int"}, {"Name": "team", "Type": "string"}],
                              "Location": f"s3://{bucket}/data/js/", "InputFormat": TEXT_IN, "OutputFormat": TEXT_OUT,
                              "SerdeInfo": {"SerializationLibrary": "org.openx.data.jsonserde.JsonSerDe"}}})
    # Parquet
    import pyarrow as pa
    import pyarrow.parquet as pq
    buf = io.BytesIO()
    pq.write_table(pa.table({"id": pa.array([1, 2, 3], pa.int64()), "team": ["a", "b", "a"]}), buf)
    s3.put_object(Bucket=bucket, Key="data/pq/part-0.parquet", Body=buf.getvalue())
    g.create_table(DatabaseName=db, TableInput={
        "Name": "pq", "TableType": "EXTERNAL_TABLE", "Parameters": {"classification": "parquet"},
        "StorageDescriptor": {"Columns": [{"Name": "id", "Type": "bigint"}, {"Name": "team", "Type": "string"}],
                              "Location": f"s3://{bucket}/data/pq/",
                              "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                              "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                              "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"}}})
    # パーティション付き：S3 には 2 日分あるが、カタログに登録するのは 1 日分だけ
    s3.put_object(Bucket=bucket, Key="data/pt/dt=2026-11-01/f.csv", Body=b"1\n2\n")
    s3.put_object(Bucket=bucket, Key="data/pt/dt=2026-11-02/f.csv", Body=b"3\n")
    g.create_table(DatabaseName=db, TableInput={
        "Name": "pt", "TableType": "EXTERNAL_TABLE", "PartitionKeys": [{"Name": "dt", "Type": "string"}],
        "StorageDescriptor": _csv_sd(f"s3://{bucket}/data/pt/", [("id", "int")])})
    g.create_partition(DatabaseName=db, TableName="pt", PartitionInput={
        "Values": ["2026-11-01"], "StorageDescriptor": _csv_sd(f"s3://{bucket}/data/pt/dt=2026-11-01/", [("id", "int")])})


def scenario(rec: Recorder) -> None:
    ath, g, s3 = client("athena"), client("glue"), client("s3")
    bucket = create_bucket("probe-athena")
    rec.defer(lambda: empty_and_delete_bucket(bucket))
    db = f"probe_{short_id()}"
    wg = f"probe-wg-{short_id()}"
    rec.defer(lambda: g.delete_database(Name=db))
    _setup_tables(g, s3, db, bucket)

    # --- 管理系 ---
    rec.call(ath, "get_work_group", note="存在しないワークグループ", expect_error=True, WorkGroup=f"missing-{short_id()}")
    rec.call(ath, "create_work_group", Name=wg, Configuration={
        "ResultConfiguration": {"OutputLocation": f"s3://{bucket}/results/"},
        # EnforceWorkGroupConfiguration を True にすると、CTAS で external_location を指定できない
        "EnforceWorkGroupConfiguration": False, "EngineVersion": {"SelectedEngineVersion": "AUTO"}})
    rec.defer(lambda: ath.delete_work_group(WorkGroup=wg, RecursiveDeleteOption=True), ignore=("NotImplemented", "InvalidRequestException"))
    rec.call(ath, "get_work_group", WorkGroup=wg)
    rec.call(ath, "list_work_groups")
    rec.call(ath, "list_data_catalogs")
    rec.call(ath, "list_engine_versions")
    rec.call(ath, "list_databases", CatalogName="AwsDataCatalog")
    rec.call(ath, "get_database", CatalogName="AwsDataCatalog", DatabaseName=db)
    rec.call(ath, "list_table_metadata", CatalogName="AwsDataCatalog", DatabaseName=db)
    rec.call(ath, "get_table_metadata", CatalogName="AwsDataCatalog", DatabaseName=db, TableName="scores")
    q = Runner(rec, ath, wg, db)

    # --- 1. 基本 ---
    state, _, ex = q.check("基本：CSV の count と sum が正しい（5 件・402）", "SELECT count(*), sum(score) FROM scores",
                           [["5", "402"]], note=None)
    q.check("基本：WHERE / GROUP BY / ORDER BY の結果が正しい",
            "SELECT team, avg(score) FROM scores WHERE score >= 70 GROUP BY team ORDER BY team", [["a", "89.0"], ["b", "75.0"]])
    q.check("基本：ウィンドウ関数（row_number）が使える",
            "SELECT name FROM (SELECT name, row_number() OVER (PARTITION BY team ORDER BY score DESC) AS r FROM scores) WHERE r = 1 ORDER BY name",
            [["bob"], ["erin"]])
    q.check("基本：テーブルがない SQL は FAILED になる", "SELECT * FROM missing_table", ERROR, note="テーブルがない SQL")
    if state == "SUCCEEDED":
        scanned = ex.get("Statistics", {}).get("DataScannedInBytes")
        rec.check("基本：スキャン量（DataScannedInBytes）が 0 より大きい", bool(scanned), f"{scanned} バイト", silent=True)
        keys = [o["Key"] for o in s3.list_objects_v2(Bucket=bucket, Prefix="results/").get("Contents", [])]
        rec.check("基本：結果ファイル（.csv と .csv.metadata）が S3 に書かれる",
                  any(k.endswith(".csv") for k in keys) and any(k.endswith(".metadata") for k in keys), f"{len(keys)} 個", silent=True)
    _, _, ex = q.run("SELECT 1 + 1")
    col = (ex.get("columns") or [{}])[0]
    rec.check("基本：名前のない列が _col0（型は integer）になる", (col.get("Name"), col.get("Type")) == ("_col0", "integer"),
              f"{col.get('Name')} / {col.get('Type')}", silent=True)

    # --- 2. ファイル形式とパーティション ---
    q.check("形式：JSON（OpenX JsonSerDe）のテーブルを読める", "SELECT count(*) FROM js", [["2"]])
    q.check("形式：Parquet のテーブルを読める", "SELECT team, count(*) FROM pq GROUP BY team ORDER BY team", [["a", "2"], ["b", "1"]])
    q.check("パーティション：カタログに登録した 1 日分だけを読む（2 件）", "SELECT count(*) FROM pt", [["2"]])
    q.check("パーティション：パーティション列（dt）で集計できる", "SELECT dt, count(*) FROM pt GROUP BY dt", [["2026-11-01", "2"]])
    state, _, ex = q.run("MSCK REPAIR TABLE pt", note="MSCK REPAIR TABLE")
    rec.check("パーティション：MSCK REPAIR TABLE が通る", state == "SUCCEEDED", f"{state}: {ex.get('reason', '')[:60]}".rstrip(": "))
    if state == "SUCCEEDED":
        q.check("パーティション：MSCK REPAIR TABLE のあと 2 日分（3 件）になる", "SELECT count(*) FROM pt", [["3"]])
    else:  # 失敗したのに件数だけ見ると、登録を無視して全部読むエンジンでは「合っている」ように見えてしまう
        rec.check("パーティション：MSCK REPAIR TABLE のあと 2 日分（3 件）になる", None, "MSCK REPAIR TABLE が失敗したので確かめられない")

    # --- 3. Trino の SQL の方言（使えなければエラーになる） ---
    dialect = [
        ("approx_distinct", "SELECT approx_distinct(team) FROM scores", [["2"]]),
        ("from_iso8601_timestamp / date_format",
         "SELECT date_format(from_iso8601_timestamp('2026-11-13T00:00:00Z'), '%Y/%m')", [["2026/11"]]),
        ("date_add と DATE リテラル", "SELECT CAST(date_add('day', 1, DATE '2026-11-13') AS varchar)", [["2026-11-14"]]),
        ("ARRAY と cardinality", "SELECT cardinality(ARRAY[1, 2, 3])", [["3"]]),
        ("CROSS JOIN UNNEST", "SELECT sum(x) FROM (SELECT 1) CROSS JOIN UNNEST(ARRAY[1, 2, 3]) AS t(x)", [["6"]]),
        ("regexp_extract", "SELECT regexp_extract('abc123', '[0-9]+')", [["123"]]),
        ("json_extract_scalar", """SELECT json_extract_scalar('{"a":{"b":7}}', '$.a.b')""", [["7"]]),
        ("max_by", "SELECT max_by(name, score) FROM scores", [["erin"]]),
        ("TRY_CAST", "SELECT coalesce(TRY_CAST('abc' AS integer), -1)", [["-1"]]),
        ("VALUES 句", "SELECT count(*) FROM (VALUES 1, 2, 2) AS t(x)", [["3"]]),
        ("\"$path\" 疑似列", 'SELECT count(DISTINCT "$path") FROM scores', [["1"]]),
    ]
    for label, sql, expected in dialect:
        q.check(f"方言：{label}", sql, expected)

    # --- 4. 意味の違い（エラーにならず、違う結果が返ると気づけない） ---
    semantics = [
        ("0 で割るとエラーになる", "SELECT 1 / 0", ERROR),
        ("数値にできない文字列の CAST はエラーになる", "SELECT CAST('abc' AS integer)", ERROR),
        ("文字列と数値の足し算はエラーになる", "SELECT '1' + 1", ERROR),
        ("LIKE は大文字と小文字を区別する", "SELECT count(*) FROM scores WHERE name LIKE 'ALICE'", [["0"]]),
        ("真偽値は true / false で返る", "SELECT 1 = 1", [["true"]]),
        ("整数どうしの割り算は整数になる", "SELECT 7 / 2", [["3"]]),
        ("小数リテラルは double として扱う（Athena の既定。本物で確認）", "SELECT typeof(1.5)", [["double"]]),
        ("文字数は文字単位で数える", "SELECT length('日本語')", [["3"]]),
    ]
    for label, sql, expected in semantics:
        q.check(f"意味：{label}", sql, expected)

    # --- 5. 書き込み ---
    state, _, _ = q.run(f"CREATE DATABASE {db}_ddl", note="DDL: CREATE DATABASE")
    rec.defer(lambda: g.delete_database(Name=f"{db}_ddl"))
    try:
        g.get_database(Name=f"{db}_ddl")
        reflected = True
    except Exception:  # noqa: BLE001
        reflected = False
    rec.check("書き込み：CREATE DATABASE が Glue に反映される", state == "SUCCEEDED" and reflected, str(state), silent=state == "SUCCEEDED")
    ddl = (f"CREATE EXTERNAL TABLE scores2 (id int, name string, score int, team string) "
           f"ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' LOCATION 's3://{bucket}/data/scores/' "
           "TBLPROPERTIES ('skip.header.line.count'='1')")
    q.run(ddl, note="DDL: CREATE EXTERNAL TABLE")
    q.check("書き込み：CREATE EXTERNAL TABLE したテーブルを読める", "SELECT count(*) FROM scores2", [["5"]])
    q.run(f"CREATE TABLE ctas WITH (format = 'PARQUET', external_location = 's3://{bucket}/ctas/') AS "
          "SELECT team, count(*) AS n FROM scores GROUP BY team", note="CTAS")
    q.check("書き込み：CTAS で作ったテーブルを読める", "SELECT n FROM ctas ORDER BY team", [["3"], ["2"]])
    ctas_files = s3.list_objects_v2(Bucket=bucket, Prefix="ctas/").get("Contents", [])
    rec.check("書き込み：CTAS が S3 にファイルを書く", bool(ctas_files), f"{len(ctas_files)} 個")
    q.run(f"CREATE TABLE ice (id bigint, team string) LOCATION 's3://{bucket}/ice/' TBLPROPERTIES ('table_type' = 'ICEBERG')",
          note="Iceberg: CREATE TABLE")
    q.run("INSERT INTO ice VALUES (1, 'a'), (2, 'b')", note="Iceberg: INSERT")
    q.check("書き込み：Iceberg テーブルに INSERT して読める", "SELECT count(*) FROM ice", [["2"]])
    q.run("DROP TABLE ice", note="Iceberg: DROP TABLE")

    rec.call(ath, "create_named_query", Name="probe", Database=db, QueryString="SELECT 1", WorkGroup=wg)
    rec.call(ath, "list_named_queries", WorkGroup=wg)
    rec.call(ath, "list_query_executions", WorkGroup=wg)
    rec.call(ath, "delete_work_group", WorkGroup=wg, RecursiveDeleteOption=True)


def run() -> dict:
    return run_scenario("athena", scenario)
