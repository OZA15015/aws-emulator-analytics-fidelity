# aws-emulator-analytics-fidelity

AWS Emulator で、分析系サービス（Kinesis Data Streams / Data Firehose / Glue / Athena / S3 Tables / EMR Serverless / Redshift Data API）がどこまで本物どおりに動くかを調べるスクリプトです。

同じシナリオを AWS Emulator と本物の AWS に流し、次の 2 つを記録して Markdown の表（`results/map.md`）にします。

1. **API の応答**：HTTP ステータス、エラーコード、応答の形（キーの一覧）
2. **動いたかの確認**：送ったデータが届いたか、SQL の結果が正しいか、ジョブが実行されたか、権限のない呼び出しが拒否されたか

2 の確認が期待と違ったときは、**出方**も分けて記録します。

| 記号 | 意味 | テストへの影響 |
|---|---|---|
| ✅ | 期待どおり | |
| ❌ | エラーや未実装（501）になった | テストが落ちるので気づける |
| ⚠️ | エラーにならず、違う結果が「成功」として返った | テストが通ってしまうので気づきにくい |
| — | 前の手順が失敗して確かめられなかった | |

## 結果（2026-11-29、エミュレータ v1.0.815 と本物の東京リージョン）

同じ EC2 から、エミュレータ（v1.0.815）と本物の AWS（東京リージョン）に同じシナリオを流し、本物の結果を正解にして判定しています。ドキュメントから立てた期待値が本物で外れた確認は、`probe/compare.py` の `REAL_CORRECTIONS` に理由と一緒に置いています。

| サービス | 呼んだ API | 未実装（501） | 確認 | ✅ | ❌ | ⚠️ | — |
|---|---|---|---|---|---|---|---|
| Kinesis Data Streams | 26 | 0 | 18 | 17 | 1 | 0 | 0 |
| Data Firehose | 17 | 0 | 17 | 17 | 0 | 0 | 0 |
| Glue | 41 | 0 | 35 | 33 | 1 | 1 | 0 |
| Athena | 40 | 0 | 37 | 23 | 10 | 4 | 0 |
| S3 Tables | 26 | 0 | 8 | 7 | 1 | 0 | 0 |
| EMR Serverless | 14 | 0 | 4 | 4 | 0 | 0 | 0 |
| Redshift Data API | 27 | 0 | 18 | 12 | 2 | 4 | 0 |
| IAM の評価（権限のないロールで呼ぶ） | 2 | 0 | 15 | 10 | 0 | 5 | 0 |
| 通し（Kinesis → Firehose → S3 → Glue → Athena） | 9 | 0 | 8 | 8 | 0 | 0 | 0 |
| **合計** | 202 | 0 | 160 | 131 | 15 | 14 | 0 |

全 API と全確認の表は [`results/map.md`](results/map.md)、11/14 の版（v1.0.382、`results/emulator-v1.0.382.json`）との差分も同じファイルにあります。

## 仕組み

```
probe/scenarios/*.py  サービスごとの「作る → 使う → 確かめる → 消す」
        │
        ├─ TARGET=emulator ─→ results/emulator.json（保存名は RESULT_NAME で変えられる）
        └─ TARGET=aws ──────→ results/aws.json
                                   │
                        python -m probe.compare [--baseline 古い結果]
                                   │
                           results/map.md
```

| シナリオ | 見ているもの |
|---|---|
| `kinesis` | シャードへの振り分け（MD5・ExplicitHashKey）、順序、シャード分割と ChildShards、書き込み・読み出しのスロットリング、拡張ファンアウト |
| `firehose` | 6 本の配信ストリーム：無圧縮／GZIP／動的パーティショニング／Parquet 変換／Kinesis ソース／S3 権限のないロール |
| `glue` | Data Catalog、パーティション、クローラの型推定、ジョブ 4 種類（Spark の操作を 1 つずつ試すジョブを含む） |
| `athena` | 基本の集計、ファイル形式とパーティション、Trino の方言、意味の違い（エラーにならず結果が違うもの）、CTAS・Iceberg |
| `s3tables` | 管理 API、Iceberg REST カタログ、PyIceberg での読み書き |
| `emrserverless` | アプリケーションの状態遷移、Spark ジョブの実行 |
| `redshiftdata` | Data API の非同期の流れ、Redshift 固有の構文、意味の違い |
| `iam` | 権限のないロールで各サービスを呼び、拒否されるか |
| `pipeline` | Kinesis → Firehose → S3 → Glue クローラ → Athena を通しで |

## 必要なもの

- Python 3.11 以降、`pip install -r requirements.txt`
- AWS Emulator（Linux は deb / rpm、macOS と Windows は Docker）
- 本物側を流す場合は、検証用の AWS アカウントと、Python を動かせる EC2（下記のテンプレートで作るか、手持ちのもの）。リージョンは既定で東京（ap-northeast-1）で、`PROBE_REGION` で変えられる。エミュレータはどのリージョンも受け付けるが、リソースをリージョンで分けないので us-east-1 に固定している

## エミュレータで流す

```bash
# エミュレータを新しく起動して全シナリオを流す（約 5 分。Firehose のバッファ待ちと Athena のクエリが大半）
scripts/run-emulator.sh aws-emulator emulator "$(aws-emulator -v | head -1)"
python -m probe.compare                 # results/map.md を作る

# 手で流す場合
aws-emulator --telemetry off &          # 127.0.0.1:9297 で起動
source scripts/env-emulator.sh          # 接続先・認証情報・証明書を設定
TARGET=emulator python -m probe.run kinesis athena   # サービス名を並べると絞れる
```

### バージョンを比べる

AWS Emulator は更新が速いので、結果をバージョンごとに残して比べられるようにしています。

```bash
scripts/run-emulator.sh /path/to/old/aws-emulator emulator-old "v1.0.338"
scripts/run-emulator.sh aws-emulator emulator "$(aws-emulator -v | head -1)"
python -m probe.compare --baseline results/emulator-old.json   # 「バージョン間の変化」の表が付く
```

## 本物の AWS で流す（EC2 から）

本物側は、検証用アカウントの us-east-1 に立てた EC2（Amazon Linux 2023）から流す前提です。

- 認証情報は EC2 の IAM ロール（インスタンスプロファイル）を使います。アクセスキーは使いません
- 接続は Session Manager だけにして、キーペアと 22 番ポートは使いません
- 同じ EC2 に AWS Emulator の公式パッケージ（RPM）も入れられるので、エミュレータ側も同じ環境で流し直せます

### 1. EC2 を作る

`infra/probe-runner.yaml` を CloudFormation でデプロイします。

```bash
aws cloudformation deploy --region us-east-1 \
  --stack-name probe-runner \
  --template-file infra/probe-runner.yaml \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides \
    VpcId=<VPC の ID> SubnetId=<パブリックサブネットの ID> \
    RepoUrl=https://github.com/<アカウント>/aws-emulator-analytics-fidelity.git
```

| 作られるもの | 内容 |
|---|---|
| EC2 | Amazon Linux 2023、t3.medium、EBS 20GB（暗号化）、IMDSv2 必須 |
| IAM ロール | `AmazonSSMManagedInstanceCore` と `AdministratorAccess` |
| セキュリティグループ | インバウンドなし |
| 起動時の処理 | Python 3.11、git、tmux を入れ、`/opt/aws-emulator-analytics-fidelity` に clone して依存を入れる |

※`AdministratorAccess` を付けているのは、シナリオの中で IAM ロールを作り、Glue・Firehose・EMR Serverless に渡す（`iam:PassRole`）ためです。検証用アカウント以外では使わないでください。

### 2. 接続して流す

```bash
aws ssm start-session --target <インスタンス ID> --region us-east-1
```

```bash
tmux new -s probe                          # 接続が切れても止まらないように
cd /opt/aws-emulator-analytics-fidelity && source .venv/bin/activate
source scripts/env-aws.sh                  # 呼び出し元の ID に EC2 のロールが出れば OK（東京以外なら PROBE_REGION=us-east-1 などを先に export）
TARGET=aws python -m probe.run kinesis firehose athena s3tables iam   # 安くて早いもの
TARGET=aws python -m probe.run glue emrserverless redshiftdata pipeline # 時間と料金がかかるもの
python -m probe.compare                    # results/map.md が本物との比較になる
scripts/cleanup-aws.sh                     # probe で始まるリソースが残っていないか確認
```

### 3. 同じ EC2 でエミュレータ側も流す（任意）

[Getting started on Linux](https://docs.aws.amazon.com/emulator/latest/userguide/getting-started-linux.html) の RPM の手順で AWS Emulator を入れてから、次を実行します。

```bash
scripts/run-emulator.sh aws-emulator emulator "$(aws-emulator --version | head -1)"
python -m probe.compare
source scripts/env-aws.sh                  # 本物に戻すときは必ずこれを実行
```

### 4. 後片付け

```bash
scripts/cleanup-aws.sh                     # 何も出なければ OK
aws cloudformation delete-stack --stack-name probe-runner --region us-east-1
```

### 本物側の注意

- シナリオは最後に作ったものを消しますが、途中で止めた場合は `scripts/cleanup-aws.sh` で `probe-` / `probe_` で始まるリソースを確認してください
- 料金がかかるもの：EC2、Kinesis のシャード時間、Firehose の取り込み量、Glue の ETL ジョブとクローラ（DPU 時間）、Athena のスキャン量、EMR Serverless の vCPU・メモリ時間、Redshift Serverless の RPU 時間。特に Redshift Serverless は最小のベース容量（8 RPU）で作り、最後に消します
- 時間がかかるのは、Redshift Serverless のワークグループ作成、Glue のクローラとジョブ（4 本）、EMR Serverless のジョブです
- シナリオは途中で例外が出ても、作ったものを逆順に消します（`Recorder.defer`）。片付けに失敗したものは実行結果の `cleanup_errors` に出ます
- `RepoUrl` に非公開のリポジトリを渡すと、EC2 の起動時には clone できません。その場合は空のままデプロイし、接続してから手で clone してください
- IAM ロールは各シナリオの中で作って消します。ロールを作ってから使えるようになるまで 15 秒待ちます
- AWS Emulator は IAM ポリシーを評価しないため、本物でだけ権限エラーになることがあります。その場合はシナリオのロールの権限を見直してください（違いとして数えないように）

## テストと例

```bash
pip install -r requirements-dev.txt
python -m pytest tests            # プローブ自身の単体テスト（AWS にもエミュレータにもつながない）
python scripts/check_article.py   # 記事と README の数字が results/ の JSON と合っているか
ruff check .

# 例：パーティションキーの設計を、エミュレータとスタブで分けてテストする
source scripts/env-emulator.sh
python -m pytest examples -v
```

`examples/` は、記事の「使い分け」を実際のテストにしたものです。同じセッションのレコードを同じシャードに順序どおり流す
プロデューサ（`session_router.py`）を、シャードへの入り方はエミュレータで、スロットリング時の再送はスタブで確かめています。

## ディレクトリ

```
probe/
  core.py            接続先の切り替え、呼び出しと確認の記録、後片付けの保証
  setup_common.py    S3 バケットと IAM ロールの作成・削除
  scenarios/         サービスごとのシナリオ（9 本）
  run.py             シナリオを流して results/<名前>.json に保存
  compare.py         結果を表にする（本物との比較、バージョン間の比較）
tests/               プローブの単体テスト
examples/            エミュレータとスタブを使い分けたテストの例
scripts/             環境変数の設定、エミュレータでの一括実行、後片付け
infra/               本物側を流す EC2 の CloudFormation テンプレート
.github/workflows/   単体テスト・lint・記事の数字の照合（CI）
docs/                上流（aws/aws-emulator）に報告する内容の下書き
results/             実行結果
article.md           記事の下書き
```
