# onchain-executor

BSC の Venus Core Pool と Aave V3 を対象にした、フラッシュローン原子清算の実行側リポジトリです。調査・検証は別リポジトリ `onchain` で行います。

## 現在の状態(2026-12-16)

**フェーズ4(少額の本番送信)の段階です。** 両コントラクトは BSC にデプロイ済みで、ボットは Docker Compose で `SEND_MODE=live` として稼働しています。送るのは手動で武装している間だけです。この日の 13:34 時点では未武装で、送信の記録はありません。最新の状態は管理画面か MCP の `get_bot_health` で確認します。

| 段階 | 内容 | 状態 |
|---|---|---|
| フェーズ1 | 清算コントラクトと、過去ブロックのフォーク検証 | 完了([総括](verification/reports/summary.md)) |
| フェーズ2 | ドライラン監視ボット、読み取り専用 MCP、管理画面 | 完了([24 時間測定](docs/reports/2026-12-16-24h-measurement.md)) |
| フェーズ3 | 送信の経路と安全装置 | 完了 |
| フェーズ4 | 少額の本番送信 | 稼働中([確認事項](docs/live-checklist.md)) |
| フェーズ5 | 先着の改善 | [調査中](docs/phase5-notes.md)。有料サービスは未契約 |

| デプロイ先 | アドレス |
|---|---|
| `VenusLiquidator` | `0xFD321132D21F7bf914cA14619eAE13FaF60d883E` |
| `AaveV3Liquidator` | `0xDCBE626f984Ac777ba76677E65721022dEc213b0` |

## フォルダ構成

```
contracts/              本番になりうる Solidity
verification/
  test/unit/            単体テスト(RPC 不要)
  test/fork/            フォーク検証
  discovery/            清算イベントの収集スクリプト
  cases/                検証対象の JSON
  reports/              検証結果と総括
  logs/                 アクションのログ(Git に入れない)
bot/                    Rust の監視・送信ボット、読み取り専用の MCP と管理画面
compose*.yaml           本番の常駐構成
scripts/                更新・切り戻し(deploy.sh)とその試験
deploy/                 旧 systemd ユニット(切り戻し用)
state/                  bot.sqlite とログ(Git に入れない)
docs/                   運用手順、測定と調査の記録、設計書
```

## 準備

必要なもの: [mise](https://mise.jdx.dev/)(Foundry 1.10.1 を入れる)、Node.js、BSC のアーカイブ対応 RPC の API キー。

```bash
mise install
forge soldeer install
(cd verification/discovery && npm ci)
cp .env.example .env    # BSC_ARCHIVE_RPC_URL= に API キー付きの URL を書く
chmod 600 .env
bash verification/check-rpc.sh
```

## 実行

```bash
# 単体テスト
forge test --match-path 'verification/test/unit/*'
(cd verification/discovery && npm test)

# フォーク検証(.env を読み込んでから。Venus は約3分、Aave は約6分)
set -a && . ./.env && set +a
forge test --match-path 'verification/test/fork/Venus*' -vv
forge test --match-path 'verification/test/fork/Aave*' -vv
```

フォーク検証は `verification/reports/*.json` を上書きします。

清算ケースの収集と追加:

```bash
cd verification/discovery
npm run discover -- scan --protocol venus --count 30
npm run discover -- enrich --protocol venus            # txHash と source だけの行を埋める
npm run discover -- enrich --protocol venus --refresh  # 既存の行を再計算する
```

`onchain` の実績を足すときは、`verification/cases/*.json` の `cases` に `{"protocol": "venus", "source": "onchain", "txHash": "0x..."}` の行を追加して `enrich` を実行します。

## 監視・送信ボット

### 準備

サービスを動かすユーザーの `~/Projects/onchain-executor` にリポジトリを置きます。リポジトリ直下の `.env` に、NodeReal のアーカイブ RPC URL を `BSC_ARCHIVE_RPC_URL` として設定し、`chmod 600 .env` を実行します。ボットがファイルを直接読み込みます。MCP は RPC の設定を必要としません。

NodeReal の使用量を確認するには、同じ `.env` の `NODEREAL_ACCOUNT_API_KEY` に Account API キー（16 進数 32 桁）またはポータルの `cu-consumption` URL を設定します（任意）。`bot run` は起動時と以後 1 時間ごとに UTC 月初からの使用量を取得します。取得に失敗しても監視は続きます。`get_bot_health` と `bot report` には今月の使用 CU、月枠 10,000,000 CU の残り（最小 0）、最終取得時刻（Unix ミリ秒）が表示されます。今月の取得実績がなければ、それぞれ `nodereal_usage: null`、`unavailable` と表示されます。

リポジトリのルートで実行します。

```bash
forge build
(cd bot && cargo build --release --offline)
bot/target/release/bot doctor
bot/target/release/bot backfill
```

監視は `forge build` が生成する `out/` の成果物を使います。`backfill` は中断しても続きから実行できます。公開 RPC の継続確認には `bot/target/release/bot doctor --soak` を使います。

### ブロックの受信元

`bot run` は publicnode の WebSocket を購読し、同時に BlockRazor へ `eth_getBlockByNumber` を問い合わせます(次のブロックが出る頃だけ)。同じ番号は先に届いた方を使います。`.env` の `HEAD_POLL=off` で問い合わせを止められます。問い合わせが失敗したときは 60 秒休み、WebSocket はそのまま使います。

操作ログには次を残します。`head`(受け付けたブロックと `source`)、`head_late`(後から届いた方)、`head_poll`(停止と再開)、`head_disconnect`(`covered: true` は問い合わせで受信が続き、欠落にしなかった切断)、`start`(起動時の `head_poll`)、`block`(判定の内訳 `price_ms`・`health_ms`)、`trial_rest`(5 分休ませた口座。`reason` は `tiny_profit`=全ペアの粗利益が `SEND_MIN_GROSS_USD` 未満、`small_collateral`=どの担保も `MIN_DEBT_USD` 未満)。

### 送信判断の記録

`bot run` の `SEND_MODE` は既定で `off` です。`.env` で `shadow` にすると、借り手ごとに差引利益が最大の黒字試行を判定し、送る場合は `Shadow`、見送る場合は `Skipped` と理由を記録します。`off` と `shadow` は署名も送信も行いません。`fork` は試験専用で `bot run` では受け付けません。`live` は下の「本番送信（live）」の条件をすべて満たしたときだけ起動します。

| 設定 | 既定値 | 意味 |
|---|---:|---|
| `MIN_DEBT_USD` | 20 | 監視する借入額、試算する担保額、実清算を分類する返済額の下限（ドル、正の有限値） |
| `SEND_MIN_GROSS_USD` | 1 | 最低粗利益（ドル） |
| `SEND_MAX_GAS_PERCENT` | 50 | 粗利益に対するガス代の上限（%） |
| `SEND_DAILY_LOSS_USD` | 5 | 当日（UTC）の失敗ガス代と今回の最大ガス代の合計上限（ドル） |
| `SEND_MAX_FAILURES` | 3 | 連続 revert による停止回数 |

送信時はガス上限まで使っても粗利益がガス代を上回ることを確認します。`minProfit` はこの上限分のガス代を返済資産に換算し、最小単位に切り上げます。失敗時にはガス代がかかります。

VAI の清算は `SEND_MODE` が何でも送信しません(コントラクトが未デプロイ)。借り手ごとの VAI の最良の試行は、他の送信判断とは別に、モード `shadow` の行として `Shadow` か `Skipped` で記録します。利益は USDT です。

### 本番送信（live）

`SEND_MODE=live` は少額の本番送信用です。次の項目が1つでも欠けるか照合に失敗すると、起動しません（手順は `docs/live-checklist.md`）。

| 設定 | 意味 |
|---|---|
| `SEND_RPC_URL` | 送信・再シミュレーション・nonce 確認に使う HTTP エンドポイント1本（秘密。ログに出ません） |
| `SEND_KEY_FILE` | 署名鍵のファイル。リポジトリ外・所有者が実行ユーザー・権限 0600 以下・16進64桁1行 |
| `SEND_VENUS_LIQUIDATOR` / `SEND_AAVE_LIQUIDATOR` | デプロイ済みコントラクトのアドレス |
| `SEND_VENUS_CODEHASH` / `SEND_AAVE_CODEHASH` | 期待する `eth_getCode` の keccak256 |
| `SEND_PROFIT_RECEIVER` | コントラクトに設定した利益の回収先 |
| `SEND_MAX_REPAY_USD` | 1回の返済額の上限（既定 2000 ドル）。live では、返せる額が上限を超える口座は上限の大きさ（とその半分、4分の1）で試す |
| `SEND_MAX_GAS_GWEI` | ガス価格の上限（既定 3 Gwei） |
| `WEBHOOK_URL` | 任意。Discord の Webhook（送信結果・停止・異常・毎朝のまとめ） |

`bot run` は毎回、起動時に `state/ARMED` を削除します。削除できなければ起動を中止します。shadow で作ったファイルを引き継がないため、クラッシュ後の自動再起動でも武装は解除されます。live の起動と正常性を確認してから手動で武装してください。

送るのは `bot send-arm --hours N`（1〜72）で武装している間だけです。武装していない・期限切れ・`bot send-disarm` 後は、`Shadow` と同じく記録だけです。`state/STOP` は常に最優先です。送信前に `eth_call` で再シミュレーションし、失敗したら送りません。起動時に保存済みの nonce とチェーンの nonce が食い違う、または未確定の送信が残っているときは、再起動するまで送りません。

`state/STOP` があるとき、未確定の送信があるとき、試行から 2 ブロック以上進んだとき、同じ借り手への送信判断から 60 秒未満のとき、必要な価格やガス見積もりがないときも見送ります。MCP の `get_bot_health` の `send` で状態を、`list_recent_sends` で直近の記録とその範囲の理由別件数を確認できます（既定 20 件、最大 1,000 件）。同じ借り手・同じ理由の見送りは 60 秒間に 1 行まで記録します。

署名と送信の通し試験はループバック上の Anvil 専用です。ビルド済みの `out/` と環境変数 `BSC_ARCHIVE_RPC_URL` が必要です。公開テスト鍵だけを使います。

```bash
nice -n 19 cargo test -j 1 --manifest-path bot/Cargo.toml --test fork_send -- --ignored --test-threads=1
```

武装前の確認と詰まったときの手順は[本番送信の確認と運用手順](docs/live-checklist.md)を参照してください。

送信途中で停止し、起動時に本番送信が `Pending` または `Unknown` の場合は、後からレシートが届いても自動再送・自動解除しません。取引と nonce を確認し、`bot send-release --confirm` で解除してから再起動してください。nonce が未消費の場合やレシートの取得に失敗した場合は解除できません。消費済みでレシートが存在しない場合は、ガス上限分を失敗として計上します。

同じ署名アドレスから別の取引を行い、未解決の送信がなくても nonce が先に進んだ場合は、[nonce の再設定手順](docs/live-checklist.md#nonce-の再設定)に従います。

### 履歴と CSV 出力

`bot run` は起動・正常停止時刻、ビルド時の Git SHA（未指定時は `unknown`）、送信モード、上限値と公開 RPC 名を保存します。監視価格はプロトコル・資産ごとに初回と変化時だけ整数のまま記録します。[ログと履歴の保管](docs/log-retention.md)も参照してください。

`bot export-data --from 2026-01-01 --to 2026-01-31 --out DIR` は日本時間の両端を含む期間で、機会・試行・欠落・実行は開始時刻、送信は判断時刻、清算はブロック時刻、価格は観測時刻で抽出します。全送信モードを含む 7 種の CSV（0600）を作成し、既存ファイルは上書きしません。

### 送信の年次レポート

```bash
bot export-sends --year 2026 --live-only --out sends.csv
bot export-monthly --year 2026 --out monthly.csv
```

送信判断時刻（日本時間）で年を区切り、ローカルの SQLite から UTF-8 の CSV を出力します。RPC は使いません。`--out` を省くと標準出力に書き出し、既存ファイルは上書きしません。明細は既定で shadow モードと本番の `Shadow` 判定を除き、試験用の fork を含みます。`--include-shadow` で記録のみの判断を含め、`--live-only` で本番モードに絞れます。`profit_raw` は保存されたトークンの最小単位、`profit_token` は記録上の債務資産アドレスです。

月別の `live_sent` は本番の送信試行数（Pending・Unknown・Released を含む）、`shadow_would_send` は Shadow 判定数です。`estimated_profit_usd` は本番の Success の推定粗利益から推定ガス代を引いた合計です。金額は保存値がある分だけ集計し、該当額がない欄は空欄です。MCP の `export_sends_summary` に `year` を渡すと同じ月別集計と列の説明を取得できます。

USD 金額は送信判断時の価格に基づく推定値で、会計上の確定額ではありません。円換算・取得価額の算定・勘定科目の判断は会計ツール／税理士側で行ってください。Cryptact カスタムファイルは Action の値が未確認のため、出力未実装です。

### Docker Compose で常駐・更新

Linux のホスト上で、上の手順で `.env` と `forge build` 済みの `out/` を用意します。リポジトリ直下で実行します。

旧 systemd ユーザーサービスから初めて移行するときは、まず次のコマンドで停止し、自動起動も無効にします。

```bash
systemctl --user disable --now onchain-bot onchain-mcp
```

手動起動した bot や、8787・8788 番を使う別の MCP・ダッシュボードも停止します。次のコマンドで両ポートの待ち受けがないこと（出力なし）を確認してください。エラーや出力があれば、解消するまで先に進みません。

```bash
ss -H -ltnp '( sport = :8787 or sport = :8788 )'
```

本番送信時は以下の操作と更新の前に `export COMPOSE_FILE=compose.yaml:compose.live.yaml` を実行し、`SEND_KEY_HOST_FILE` にリポジトリ外の鍵の絶対パスを export します。

```bash
export COMPOSE_DISABLE_ENV_FILE=1
export BOT_UID="$(id -u)" BOT_GID="$(id -g)" BOT_TAG="$(git rev-parse --short HEAD)"
mkdir -p state
docker compose build --build-arg "GIT_SHA=$(git rev-parse HEAD)" bot
docker compose run --rm bot backfill  # 未実施の場合のみ
docker compose run --rm bot send-disarm
docker compose up -d --no-build
docker compose logs -f bot
```

起動後は未武装です。状態を確認してから、次のコマンドで武装と解除をします。

```bash
docker compose exec -T bot bot send-arm --hours 24
docker compose exec -T bot bot send-disarm
```

`BOT_STATE_DIR`（既定 `./state`）と `BOT_ENV_FILE`（既定 `./.env`）でマウント元を変更できます。UID/GID の既定はともに 1000 です。実行ユーザーに state の書き込み権限を与えます。MCP とダッシュボードはホストの 127.0.0.1 のみで待ち受けます。

鍵は実行 UID が所有する 0600 以下、ハードリンクなしの通常ファイルにします。bot だけが `/run/secrets/send` に読み取り専用でマウントします。ほかの live 設定は「本番送信（live）」を参照してください。

コンテナには `timedatectl` がないため、`bot doctor` だけでは時刻同期を確認できません。ホストで `timedatectl show -p NTPSynchronized` の結果が `NTPSynchronized=yes` であることと、`timedatectl timesync-status` のオフセットを確認します。

更新は変更をコミットした状態で `scripts/deploy.sh` を実行します。稼働中の bot に鍵のマウントがあり、上記の Compose ファイル指定や鍵のパスが一致しなければ、停止前に中止します。武装を解除し、未解決の送信があれば中止します。バックアップ後に短縮 SHA でビルドし、切り替え後 120 秒以内に新しいブロック行と bot・mcp・dashboard の稼働を確認できなければ旧イメージに戻し、復旧後も同じ検査を行います。復旧失敗時は武装せず、各サービスのログとブロックの進みを確認します。手動で戻す場合は `scripts/deploy.sh --rollback <タグ>` を使います。直前のタグは `state/previous-tag` に保存されます。旧イメージは残し、**DB スキーマの変更は旧版と互換性のある追加だけ**にします。以後の Compose 操作では稼働中のタグに `BOT_TAG` を合わせます。更新・切り戻し後は状態を確認し、必要な場合だけ手動で再度 arm します。

`bot run` は直近の保存から 24 時間ごと（未保存なら起動時）にバックアップします。手動では `docker compose exec bot bot backup` を実行します。`state/backups/` に UTC 日時付きで検査済みの直近 7 件を保存します。復元時は送信を解除し、全サービスを停止してから、現在の `bot.sqlite` と同名の `-wal`、`-shm` があれば一緒に別の場所へ退避します。実行ユーザーで `install -m 600 state/backups/<保存名> state/bot.sqlite` を実行し、`docker compose up -d --no-build` で起動します。復元時点以後の送信履歴が失われるため、再度 arm する前にチェーン上の取引と nonce を照合します。

### Compose から旧 systemd 版に戻す場合

同じ Compose 設定で次を順に実行します。途中で失敗したら中断してください。未解決の送信は切り戻し前に照合します。

```bash
docker compose exec -T bot bot send-disarm
docker compose stop bot
docker compose run --rm --no-deps bot check-sends
docker compose down
ss -H -ltnp '( sport = :8787 or sport = :8788 )'
```

両ポートが空き、他の bot が停止していることを確認します。旧サービスが同じ DB を参照し、スキーマに対応していることを確認し、ホスト側の設定はまず `SEND_MODE=off` に戻します。旧ユニットが残っていれば `systemctl --user enable --now onchain-bot onchain-mcp` で起動し、`systemctl --user status onchain-bot onchain-mcp` と MCP でブロックの更新を確認します。ダッシュボードは必要に応じて別途起動します。

### 手元の端末から MCP を使う

MCP は `127.0.0.1:8787` で待ち受けます。手元の端末で `<host>` を SSH の接続先に置き換えて実行し、接続を開いたままにします。

```bash
ssh -N -L 8787:127.0.0.1:8787 <host>
```

別の端末で Claude Code に登録します。

```bash
claude mcp add --transport http onchain http://127.0.0.1:8787/mcp
```

MCP の `get_daily_summary` は、JST 日・プロトコル・借り手ごとに試行利益の最大値を集計します。`simulated_profit_on_liquidated_opportunities_usd` は実際の清算イベントに結び付いた機会の試行利益です。`profitable_never_liquidated_borrowers` と `profitable_never_liquidated_usd` は、その日の機会に対応する清算が観測されなかった黒字の借り手数と試行利益です。照合が 8 回失敗した時点で `Pending` のイベントだけが `Unresolved` になります。分類済みのイベントは、再現に 8 回失敗しても分類・理由・受信時の分類と利益を保持します。失敗理由を再現結果に記録して再試行を終え、推定額なしで完了した件数（`completed_without_estimate`）に含めます。

清算に結び付かなかった終了済みの機会のうち、再起動で閉じたもの、停止・再起動の欠落区間（`downtime`・`restart`）と重なったもの、清算ログの取り込みが終了ブロックに達していないもの（カーソル未設定を含む）が「結果不明」です。判定失敗・ウォームアップ・ヘッドの取りこぼしだけなら「清算なしで終了」に数えます。継続中の機会はどちらにも含めません。欠落区間の集計対象は変わりません。

`get_bot_health` と `bot report` は清算ログの観測ヘッドからの遅れ、`Pending` の件数と最古のイベントの経過時間、UTC 月初からのアーカイブ RPC 呼び出し数を表示します。アーカイブ RPC の上限は UTC 日あたり 20,000 回、UTC 月あたり 220,000 回です。`bot backfill` もこの日次・月次上限を共有します。

### 清算に近い口座と発火見込み

監視プロセスは、HF が 1.10 未満で借入が `MIN_DEBT_USD` 以上の口座を約 5 秒ごとに DB へ書きます。一覧の粗利益は両プロトコルとも借入額の半分を返済し、その 5% を受け取る想定です。並び順は、対象(借入銘柄に対応し、想定の粗利益が最低ラインに届く)の口座が先で、それぞれの中では清算ラインの手前(HF 1 以上)を低い順に、続けて HF 1 未満です。管理画面は 20 件まで(最初の 5 件を表示し、残りは畳む)を担保・借入・あと何%下落・近さ・対象の列で出します。MCP の `list_near_liquidations` は全アドレスを返します(既定 20 件、最大 1,000 件)。更新が 30 秒より古い一覧は「更新が止まっています」(MCP は `stale`)になります。下落率は `1 - 1/HF` の目安です。

`get_liquidation_outlook` と管理画面の「発火見込み」は、直近 7 日のうち停止と再起動を除いた時間で割った 1 日あたりの平均です。清算可能になった口座(起動の時点で清算可能だったものは除く)、対象内の実清算、試行で利益が出た口座を分けて出します。確率ではありません。記録が 1 時間未満の間は平均を出しません。

### Tailscale Serve でダッシュボードと MCP を使う

`bot dashboard` は `127.0.0.1:8788`、`bot mcp` は `127.0.0.1:8787` で待ち受けます。どちらも待ち受け先は変えず、同じマシンの Tailscale Serve から tailnet 内だけに公開します。インターネットに公開する `tailscale funnel` は使いません。

リポジトリ直下の `.env` または環境変数に次の項目を設定し、両方のプロセスを起動し直します。環境変数を優先します。使わない項目は行ごと省略します。

- `TAILNET_HOST` にマシンの DNS 名（例 `v133-18-154-115-vir.tail3beada.ts.net`）を小文字で指定します。スキーム、ポート、パスは含めません。未設定時は `localhost` と `127.0.0.1` のみ許可します。
- `MCP_TOKEN` には 32 文字以上のランダムな秘密値を指定します。未設定時は認証がないため、tailnet で使う場合は設定を推奨します。設定するとローカルや SSH 経由でも MCP の全リクエストに認証が必要です。ダッシュボードにはトークン認証がないため、Tailscale のアクセス制御で接続元を制限してください。

```sh
tailscale serve --bg --https=443 http://127.0.0.1:8788
tailscale serve --bg --https=8443 http://127.0.0.1:8787
```

`<name>` を `TAILNET_HOST` の値に置き換え、ブラウザーで `https://<name>/` を開きます。MCP クライアントには `https://<name>:8443/mcp` を登録し、`Authorization: Bearer <token>` の `<token>` に `MCP_TOKEN` の値を指定します。

### 実際の清算イベントの分類

清算が入ったブロックを N とし、締め切りは N の作成時刻から送信先への推定片道時間を引いた時刻とします。上から順に最初に合った分類を採用します。

| 順 | 分類 | 条件 |
|---|---|---|
| 1 | 対象外 | 借りられない返済資産、実際の返済額が `MIN_DEBT_USD` 未満、担保不足なしの強制清算(Venus) |
| 2 | 同じブロックで決着 | ブロック N−1 の状態では清算可能でなかった(NodeReal で確かめる) |
| 3 | 見逃し | ボットが N−1 以前の状態で清算可能と判定し試行を終えた記録がない(理由: 一覧にない、遠い扱い、停止中、ブロックを飛ばした、RPC エラーなど) |
| 4 | 遅れた | 試行が締め切り後に終わった |
| 5 | 赤字 | 締め切り前に終えた最後の試行が黒字でなかった(理由も残す) |
| 6 | 間に合った | 締め切り前に終えた最後の試行が黒字 |

「間に合った」は実際に先着できた証拠ではありません。リアルタイム監視は公開 RPC のみを使い、過去データの収集と照合には NodeReal を使います。

## コントラクト

| ファイル | 内容 |
|---|---|
| `LiquidatorBase.sol` | Aave V3 からの借入、PancakeSwap V3 での換金、利益確認、回収先への送金 |
| `VenusLiquidator.sol` | Venus の清算(専用 Liquidator があれば経由する) |
| `AaveV3Liquidator.sol` | Aave V3 の清算 |
| `VaiLiquidator.sol` | Venus の VAI の清算(USDT を借りて VAI を買う)。未デプロイ |

- 実行できるのは所有者だけです。利益が `minProfit` に届かなければ全体が revert します。
- `minProfit` は返済資産の単位で、ガス代の上乗せは呼び出し側が行います。`minProfit` が唯一のスリッページ保護なので、実運用で 0 を渡さないでください。
- `rescue` の BNB 回収は、回収先が BNB を受け取れないと失敗します。
- 担保と返済資産が同じ場合、`LiquidationExecuted` の `collateralReceived` は返済分を差し引いた値になります。

## ルール

- 秘密鍵を読むのは `SEND_MODE=live` の `bot run` だけです。MCP と管理画面は読み取り専用で、鍵を読まず、送信も停止の解除もできません。
- 鍵はリポジトリ外に置き、ログ・DB・Git に出しません。
- すべてのアクションをログに残します。API キーと RPC の URL はログに出しません。
- コミットメッセージは日本語で書きます。
