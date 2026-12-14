# onchain-executor

BSC の Venus Core Pool と Aave V3 を対象にした、フラッシュローン原子清算の実行側リポジトリです。調査・検証は別リポジトリ `onchain` で行います。

## 現在の状態(2026-12-15)

**フェーズ1(清算コントラクトと過去ブロックのフォーク検証)は実装と検証が完了しています。**

| 段階 | 内容 | 状態 |
|---|---|---|
| フェーズ1 | 清算コントラクトと、過去ブロックのフォーク検証 | 完了([総括](verification/reports/summary.md)) |
| それ以降 | 監視ボット、読み取り専用 MCP、少額実弾 | 未着手 |

メインネットへのデプロイと実弾送金は **HOLD** です。判定条件は [memo](docs/memo.md) にあります。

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
docs/                   メモ、設計書、実装計画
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

## コントラクト

| ファイル | 内容 |
|---|---|
| `LiquidatorBase.sol` | Aave V3 からの借入、PancakeSwap V3 での換金、利益確認、回収先への送金 |
| `VenusLiquidator.sol` | Venus の清算(専用 Liquidator があれば経由する) |
| `AaveV3Liquidator.sol` | Aave V3 の清算 |

- 実行できるのは所有者だけです。利益が `minProfit` に届かなければ全体が revert します。
- `minProfit` は返済資産の単位で、ガス代の上乗せは呼び出し側が行います。`minProfit` が唯一のスリッページ保護なので、実運用で 0 を渡さないでください。
- `rescue` の BNB 回収は、回収先が BNB を受け取れないと失敗します。
- 担保と返済資産が同じ場合、`LiquidationExecuted` の `collateralReceived` は返済分を差し引いた値になります。

## ルール

- 秘密鍵を扱わず、トランザクションを送信しません。
- すべてのアクションをログに残します。API キーと RPC の URL はログに出しません。
- コミットメッセージは日本語で書きます。
