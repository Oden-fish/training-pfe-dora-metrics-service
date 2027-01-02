# training-pfe-dora-metrics-service

CloudEvents / CDEvents から DORA メトリクスを集計するサービス (Go)

デプロイの完了を知らせるイベントを受け取り、DORA メトリクスのうち「デプロイの頻度」と「変更のリードタイム」を集計します(勉強会の Ch9)。「変更失敗率」と「失敗したデプロイの復旧時間」は、まだ実装していません。Tekton の CI の結果(成功率と所要時間)も集計します。

## 仕組み

1. Argo CD が、環境の同期が終わって正常に動いたときに、CloudEvents(`com.example.argocd.application.deployed.v1`)を `POST /events` に送ります。直接でも、Knative Eventing の Broker 経由でも構いません。
2. このサービスが、イベントに入っているイメージの一覧を、サービスごとの CDEvents `service.deployed` に変換します。CDEvents を直接送っても受け取れます。
3. 前回とイメージが変わったサービスだけを、デプロイとして記録します。
4. コミットの時刻は、イメージのラベル `platform.example.com/committed-at`(各サービスの `make image` が付ける)を、レジストリから読みます。

| 場合 | デプロイの頻度 | 変更のリードタイム |
|---|---|---|
| 新しいイメージが出た | 数える | コミットからデプロイまでの時間 |
| サービスを初めて見た(このサービスを入れた時点で動いていたもの) | 数えない | 数えない |
| 前より古いコミットのイメージに戻した(ロールバック) | 数える | 数えない |
| ラベルが無い、またはレジストリから読めない | 数える | 数えない |
| 設定だけを変えた(イメージは同じ) | 数えない | 数えない |

### CI の実行

Tekton が送る CloudEvents のうち、PipelineRun が終わったときのもの(`dev.tekton.event.pipelinerun.successful.v1` と `failed.v1`)を記録します。リポジトリの名前は、PipelineRun のラベル `app.kubernetes.io/name` から読みます。取り消した実行は、集計に入れません。

### CDEvents の送信

`DORA_EVENTS_SINK` を指定すると、新しく記録したものを [CDEvents](https://cdevents.dev/) にして、その URL(Broker など)に送ります。受け取る側は、Argo CD や Tekton の形式を知らなくて済みます。

| 記録したもの | 送る CDEvents |
|---|---|
| デプロイ(初めて見たバージョンと、CDEvents で受け取ったものを除く) | `dev.cdevents.service.deployed` |
| CI の実行 | `dev.cdevents.pipelinerun.finished`(`customData` に `repository` と `startedAt` を入れる) |

送れなかったときは、3 回までやり直し、それでも送れなければログに残します。記録は残りますが、そのイベントは後から送り直しません。

### 保存

記録は、1 行に 1 件の JSON としてファイルに追記します。ファイルに書くのは 1 つのプロセスだけなので、Pod は 1 台で動かします。

## API

| エンドポイント | 内容 |
|---|---|
| `POST /events` | CloudEvents を受け取る(structured モードと binary モード)。関係のない種類のイベントは無視する |
| `GET /dora?days=30` | 環境ごと、サービスごとの集計(`days` は 1〜365。既定は 30) |
| `GET /pipelines?days=30` | リポジトリごとの CI の集計(実行の回数、失敗の回数、成功率、成功した実行の所要時間の中央値) |
| `GET /deployments` | 記録したデプロイの一覧 |
| `GET /metrics` | Prometheus の形式。`dora_deployments` と `dora_lead_time_median_seconds`(ラベル: `environment`、`service`、`window`)、`ci_pipeline_runs`(`repository`、`outcome`、`window`)、`ci_pipeline_duration_median_seconds`(`repository`、`window`) |
| `GET /healthz` | ヘルスチェック |

| 項目 | 内容 |
|---|---|
| 言語 | Go 1.27(標準ライブラリの `net/http`) |
| アプリのポート | 8085 |
| 依存サービス | なし(記録はファイルに保存する) |
| イメージのビルド | ko |

## 開発環境

標準の開発環境は「Windows の VS Code から Remote-SSH で RHEL 10 のサーバーにつなぎ、その上で Dev Container を動かす」構成です。PC とサーバーの準備は、`training-pfe-workshop` リポジトリの開発環境ガイド(`docs/dev-environment/`)の 1章と 2章を参照してください。この README では、このリポジトリに固有の手順を説明します。

### 1. クローンして Dev Container で開く

サーバーの上でクローンします(`GH_OWNER` は開発環境ガイドの 3.1 で設定した Owner)。

```bash
cd ~/work
gh repo clone "$GH_OWNER/training-pfe-dora-metrics-service"
```

1. VS Code で **File → Open Folder...** を選び、`~/work/training-pfe-dora-metrics-service` を開きます。
2. 通知の **Reopen in Container** をクリックします(またはコマンドパレットから **Dev Containers: Reopen in Container**)。
3. 初回はイメージの取得、ツールのインストール、`.devcontainer/post-create.sh`(kind のインストールなど)の実行で数分かかります。Go の拡張機能が gopls などのツールのインストールを求めたら、**Install All** をクリックします。

VS Code のターミナル(コンテナの中)で、ツールが使えることを確認します。

```bash
go version               # go1.27.x
docker version           # Client と Server の両方が表示される(サーバーの Docker Engine を使っている)
kubectl version --client
helm version
kind version
gh auth status           # サーバーでのログインが引き継がれている
```

### 2. ビルドと単体テスト

```bash
make help    # ターゲットの一覧
make build   # bin/dora-metrics-service を作る
make test    # 単体テスト(go test)
make lint    # go vet と golangci-lint。フォーマットの指摘があれば make fmt で直す
```

初回の `make lint` は、golangci-lint を `bin/` にインストールするので時間がかかります。Go の module は Docker の volume(`pfe-go-mod-cache`。Go のリポジトリで共通)に保存されるので、コンテナを作り直しても再取得しません。

### 3. ローカルで起動して API を呼ぶ

```bash
make run       # http://localhost:8085 で起動する(ソースを変えたら Ctrl+C で止めて起動し直す)
```

別のターミナルで API を呼びます。VS Code で `api/hello.http` を開き、**Send Request** をクリックしても同じです。

```bash
curl -s http://localhost:8085/hello
# {"service":"dora-metrics-service","message":"Hello, World"}

curl -s http://localhost:8085/healthz
# {"status":"UP"}
```

`api/events.http` で、デプロイのイベントを送れます。タグを変えて 2 回送ると(1 回目は「初めて見たバージョン」なので数えません)、`GET /dora` の `deployments` が 1 になります。

### 4. コンテナイメージを作る

```bash
make image                      # ko でイメージを作り、サーバーの Docker に入れる(push しない)
docker images ko.local/dora-metrics-service
docker run --rm --network=host ko.local/dora-metrics-service:sha-<SHA>
```

初回は ko を `bin/` にインストールします。タグは `sha-<コミットの短い SHA>` です。`REGISTRY` を指定すると、そのレジストリに push します(例: `make image REGISTRY=docker.io/<namespace>`)。事前に `docker login` が必要です。

### PC のブラウザで開く

Dev Container の中で起動したアプリ(8085)は、VS Code が PC に転送します。**PORTS** ビューで転送先のアドレスを確認し、ブラウザで開いてください。

## make のターゲット

| ターゲット | 内容 |
|---|---|
| `make help` | ターゲットの一覧を表示する |
| `make build` | コンパイル(`go build`。`bin/` に実行ファイルを作る) |
| `make test` | 単体テスト(`go test ./...`) |
| `make lint` / `make fmt` | 静的解析とフォーマットのチェック / 自動修正(go vet、golangci-lint) |
| `make run` | アプリをローカルで起動する(`go run`) |
| `make image` | コンテナイメージを作る(ko)。`REGISTRY` を指定すると push する |
| `make clean` | `bin/`(実行ファイルと開発ツール)を消す |

依存サービスが無いので、`make deps-up` などのターゲットはありません。

## ディレクトリ構成

```
.devcontainer/             Dev Container の定義と、初回に実行するスクリプト
api/                       動作確認用の .http ファイル
cmd/dora-metrics-service/  main パッケージ(起動と終了の処理)
internal/cdevents/         CDEvents の作成と送信
internal/dora/             デプロイと CI の実行の記録と、メトリクスの集計
internal/image/            イメージのラベル(コミットの時刻)をレジストリから読む処理
internal/ingest/           CloudEvents(Argo CD、Tekton、CDEvents)の受け取り
internal/server/           HTTP のハンドラー、Prometheus のメトリクス
.golangci.yml              golangci-lint の設定
Makefile                   共通のターゲット(CI も同じターゲットを呼ぶ)
```

Go の module のパスは `training-pfe/dora-metrics-service` です。GitHub の Owner に依存しないように、ホスト名を含めていません(このリポジトリをほかのリポジトリから import することはない前提)。

## 設定

| 設定 | 既定値 | 上書きする環境変数 |
|---|---|---|
| ポート | `8085` | `PORT` |
| デプロイの記録を保存するファイル | (空。メモリにだけ保存し、終了すると消える) | `DORA_DATA_FILE` |
| CI の実行の記録を保存するファイル | (空。同上) | `DORA_PIPELINE_RUNS_FILE` |
| CDEvents を送る URL | (空。送らない) | `DORA_EVENTS_SINK` |
| デプロイとして数えるイメージ(この文字列で始まるもの) | (空。すべてのイメージ) | `DORA_IMAGE_PREFIX` |
| HTTP のレジストリも使う | `false` | `DORA_REGISTRY_INSECURE` |

private のリポジトリのイメージを読むときは、Docker の認証の設定(`config.json`)を置いたディレクトリを `DOCKER_CONFIG` で指定します。

## バージョン

ツールのバージョンは `training-pfe-workshop` の `versions.env` に合わせています。変えるときは、次のファイルをそろえて更新してください。

| 対象 | ファイル |
|---|---|
| Go(必要な最低のバージョン) | `go.mod` |
| golangci-lint、ko | `Makefile` |
| Go の Dev Container のイメージ、kubectl、Helm、GitHub CLI | `.devcontainer/devcontainer.json` |
| kind | `.devcontainer/post-create.sh` |
