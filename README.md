# onchain-executor

BSC の Venus Core Pool と Aave V3 を対象にした、フラッシュローン原子清算の実行側リポジトリです。調査・検証は別リポジトリ `onchain` で行います。

## 現在の状態(2026-12-15)

**フェーズ1の設計と実装計画まで完了。コードはまだありません。**

| 段階 | 内容 | 状態 |
|---|---|---|
| フェーズ1 | 清算コントラクトと、過去ブロックのフォーク検証 | 実装前 |
| それ以降 | 監視ボット、読み取り専用 MCP、少額実弾 | 未着手 |

メインネットへのデプロイと実弾送金は **HOLD** です。判定条件は [memo](docs/memo.md) にあります。

## ドキュメント

- [設計・運用方針メモ](docs/memo.md)
- [フェーズ1 設計書](docs/superpowers/specs/2026-12-15-phase1-liquidation-contracts-design.md)
- [フェーズ1 実装計画](docs/superpowers/plans/2026-12-15-phase1-liquidation-contracts.md)

## フォルダ構成(予定)

```
contracts/       本番になりうる Solidity
verification/    検証専用(テスト、収集スクリプト、対象データ、結果、ログ)
docs/            メモ、設計書、計画
```

## 必要なもの

- Foundry
- Node.js
- BSC のアーカイブ対応 RPC の API キー

API キーは `.env` に `BSC_ARCHIVE_RPC_URL=` として書きます。`.env` はコミットしません。

## ルール

- このフェーズでは、秘密鍵を扱わず、トランザクションを送信しません。
- すべてのアクションをログに残します。API キーと RPC の URL はログに出しません。
