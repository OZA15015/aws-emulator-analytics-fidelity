"""Redshift Data API（Redshift Serverless のワークグループに対して）。

「動いたか」の確認：
- 非同期の流れ（ExecuteStatement → DescribeStatement → GetStatementResult）と、パラメータ・バッチ
- Redshift 固有の構文と関数（DISTKEY / SORTKEY、LISTAGG、NVL、LEN、GETDATE、:: キャスト）
- 意味の違い：エラーにならず、本物と違う結果が返らないか
"""
from __future__ import annotations

from ..core import ERROR, Recorder, client, run_scenario, short_id, timeout_for


class Runner:
    def __init__(self, rec: Recorder, rd, workgroup: str):
        self.rec, self.rd, self.wg = rec, rd, workgroup

    def run(self, sql: str, note: str | None = "repeat", params: list | None = None):
        kw = {"WorkgroupName": self.wg, "Database": "dev", "Sql": sql}
        if params:
            kw["Parameters"] = params
        r = self.rec.call(self.rd, "execute_statement", note=note, **kw)
        if not r:
            last = self.rec.calls[-1]
            return f"ExecuteStatement で {last.error_code}", None, last.error_message or ""
        sid = r["Id"]

        def done():
            s = self.rd.describe_statement(Id=sid)["Status"]
            return s in ("FINISHED", "FAILED", "ABORTED"), s

        _, state = self.rec.wait_for("stmt", done, timeout_for(180), interval=1)
        d = self.rec.call(self.rd, "describe_statement", note=note, Id=sid) or {}
        if state != "FINISHED":
            return state, None, d.get("Error", "")
        if not d.get("HasResultSet"):
            return state, [], ""
        res = self.rec.call(self.rd, "get_statement_result", note=note, Id=sid)
        if not res:
            return state, None, ""
        # Data API の値は {"longValue": 5} や {"isNull": True} の形。NULL は None にそろえる
        rows = [[None if c.get("isNull") else next(iter(c.values())) for c in row] for row in res["Records"]]
        return state, rows, ""

    def check(self, name: str, sql: str, expected, note: str | None = "repeat", params: list | None = None):
        state, rows, reason = self.run(sql, note, params)
        self.rec.check_sql(name, state, rows, expected, "FINISHED", reason)
        return state


def scenario(rec: Recorder) -> None:
    rs, rd = client("redshift-serverless"), client("redshift-data")
    ns = f"probe-ns-{short_id()}"
    wg = f"probe-wg-{short_id()}"

    rec.call(rd, "describe_statement", note="存在しないステートメント", expect_error=True,
             Id="00000000-0000-0000-0000-000000000000")
    # 準備：Redshift Serverless（Redshift Data API の外）
    if not rec.call(rs, "create_namespace", note="準備", namespaceName=ns, dbName="dev"):
        return

    def drop_all():
        # ワークグループが消えてからでないと名前空間は消せない
        try:
            rs.delete_workgroup(workgroupName=wg)
        except Exception:  # noqa: BLE001
            pass

        def gone():
            try:
                rs.get_workgroup(workgroupName=wg)
                return False, "exists"
            except Exception:  # noqa: BLE001
                return True, "deleted"

        rec.wait_for("wg deleted", gone, timeout_for(900), interval=15)
        rs.delete_namespace(namespaceName=ns)

    rec.defer(drop_all)
    if not rec.call(rs, "create_workgroup", note="準備", workgroupName=wg, namespaceName=ns, baseCapacity=8):
        return

    def available():
        s = rs.get_workgroup(workgroupName=wg)["workgroup"]["status"]
        return s == "AVAILABLE", s

    ok, detail = rec.wait_for("workgroup", available, timeout_for(900), interval=15)
    rec.check("ワークグループが AVAILABLE になる", ok, detail)
    q = Runner(rec, rd, wg)

    # --- 基本の流れ ---
    state = q.check("固有：DISTKEY / SORTKEY 付きの CREATE TABLE が通る",
                    "CREATE TABLE probe_scores (id int, team varchar(8), score int) DISTKEY(id) SORTKEY(score)", [], note="DDL")
    if state != "FINISHED":
        # 以降の確認を続けるため、Redshift 固有の句を外して作り直す
        q.check("基本：CREATE TABLE（固有の句なし）が通る", "CREATE TABLE probe_scores (id int, team varchar(8), score int)", [])
    q.check("基本：INSERT が通る", "INSERT INTO probe_scores VALUES (1,'a',90),(2,'b',75),(3,'a',82),(4,'b',60),(5,'a',95)", [], note="INSERT")
    q.check("基本：SELECT の count と sum が正しい（5 件・402）", "SELECT count(*), sum(score) FROM probe_scores", [[5, 402]], note="SELECT")
    q.check("基本：パラメータ付きの SQL（:team）が正しい結果を返す", "SELECT score FROM probe_scores WHERE team = :team ORDER BY score",
            [[60], [75]], note="パラメータ付き", params=[{"name": "team", "value": "b"}])
    q.check("基本：ウィンドウ関数（row_number）が使える",
            "SELECT id FROM (SELECT id, row_number() OVER (PARTITION BY team ORDER BY score DESC) AS r FROM probe_scores) t WHERE r = 1 ORDER BY id",
            [[2], [5]])
    q.check("基本：テーブルがない SQL は FAILED になる", "SELECT * FROM no_such_table", ERROR, note="テーブルがない SQL")
    b = rec.call(rd, "batch_execute_statement", WorkgroupName=wg, Database="dev",
                 Sqls=["CREATE TEMP TABLE t1 (x int)", "INSERT INTO t1 VALUES (1)", "SELECT * FROM t1"])
    if b:
        def bdone():
            s = rd.describe_statement(Id=b["Id"])["Status"]
            return s in ("FINISHED", "FAILED", "ABORTED"), s

        _, state = rec.wait_for("batch", bdone, timeout_for(180), interval=1)
        d = rd.describe_statement(Id=b["Id"])
        rec.check("基本：BatchExecuteStatement が FINISHED になり、文ごとの結果（3 つ）を持つ",
                  state == "FINISHED" and len(d.get("SubStatements", [])) == 3,
                  f"{state} / SubStatements {len(d.get('SubStatements', []))} 個", silent=state == "FINISHED")

    # --- Redshift 固有の構文と関数（使えなければエラーになる） ---
    q.check("固有：LISTAGG ... WITHIN GROUP",
            "SELECT team, listagg(CAST(id AS varchar), ',') WITHIN GROUP (ORDER BY id) FROM probe_scores GROUP BY team ORDER BY team",
            [["a", "1,3,5"], ["b", "2,4"]])
    q.check("固有：NVL と LEN", "SELECT nvl(NULL, 5), len('abc')", [[5, 3]])
    q.check("固有：:: によるキャスト", "SELECT '42'::int + 1", [[43]])
    q.check("固有：GETDATE()", "SELECT CASE WHEN getdate() IS NOT NULL THEN 1 ELSE 0 END", [[1]])
    q.check("固有：DATEADD / DATEDIFF", "SELECT datediff(day, '2026-11-13'::date, dateadd(day, 7, '2026-11-13'::date))", [[7]])

    # --- 意味の違い（エラーにならず、違う結果が返ると気づけない） ---
    q.check("意味：0 で割るとエラーになる", "SELECT 1 / 0", ERROR)
    q.check("意味：数値にできない文字列の CAST はエラーになる", "SELECT CAST('abc' AS int)", ERROR)
    q.check("意味：LIKE は大文字と小文字を区別する", "SELECT count(*) FROM probe_scores WHERE team LIKE 'A'", [[0]])
    q.check("意味：varchar(8) に 9 文字は入らない", "INSERT INTO probe_scores VALUES (9, '123456789', 1)", ERROR)
    q.check("意味：整数どうしの割り算は整数になる", "SELECT 7 / 2", [[3]])

    rec.call(rd, "list_databases", WorkgroupName=wg, Database="dev")
    rec.call(rd, "list_schemas", WorkgroupName=wg, Database="dev")
    rec.call(rd, "list_tables", WorkgroupName=wg, Database="dev", SchemaPattern="public")
    rec.call(rd, "describe_table", WorkgroupName=wg, Database="dev", Table="probe_scores")
    rec.call(rd, "list_statements")
    q.run("DROP TABLE probe_scores", note="DROP")
    rec.call(rs, "delete_workgroup", note="準備", workgroupName=wg)


def run() -> dict:
    return run_scenario("redshift-data", scenario)
