use super::*;
use crate::{
    abi::{AaveV3Liquidator, VenusLiquidator},
    log::Logger,
    notify::{Kind, Notifier},
    stats::now_ms,
};
use alloy::{
    consensus::{SignableTransaction, TxLegacy},
    eips::eip2718::Encodable2718,
    primitives::{B256, U512, keccak256},
    signers::{SignerSync, local::PrivateKeySigner},
    sol,
    sol_types::{SolCall, SolEvent},
};
use anyhow::{Context as _, bail, ensure};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::time::{self, Instant};

sol! {
    event LiquidationExecuted(
        address indexed borrower, address debtAsset, address collateralAsset,
        uint256 repayAmount, uint256 collateralReceived, uint256 flashFee, uint256 profit
    );
}
#[derive(Debug, PartialEq, Eq)]
pub enum Submitted {
    Skipped(Skip),
    Shadow,
    Sent { id: i64, tx_hash: B256 },
}
pub struct Sender {
    notifier: Notifier,
    db: PathBuf,
    stop: PathBuf,
    limits: Limits,
    fork: Option<Fork>,
}
enum Transport {
    Http(reqwest::Client, reqwest::Url),
    #[cfg(test)]
    Fake(Box<dyn Fn(Value) -> Value + Send + Sync>),
}
struct Fork {
    transport: Transport,
    key: PrivateKeySigner,
    venus: Address,
    aave: Address,
    chain_id: u64,
}

impl Fork {
    async fn call(&self, method: &str, params: Value) -> Result<Value> {
        let body = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params});
        let reply: Value = match &self.transport {
            #[cfg(test)]
            Transport::Fake(reply) => reply(body),
            Transport::Http(client, url) => client
                .post(url.clone())
                .json(&body)
                .send()
                .await
                .and_then(|r| r.error_for_status())
                .map_err(|_| anyhow::anyhow!("fork transport failed"))?
                .json()
                .await
                .map_err(|_| anyhow::anyhow!("invalid fork response"))?,
        };
        ensure!(
            reply["id"] == 1 && reply.get("error").is_none(),
            "fork RPC failed"
        );
        reply.get("result").cloned().context("missing fork result")
    }
    async fn nonce(&self) -> Result<u64> {
        quantity(
            &self
                .call(
                    "eth_getTransactionCount",
                    json!([self.key.address(), "latest"]),
                )
                .await?,
        )
    }
    fn sign(&self, c: &Candidate, nonce: u64) -> Result<(Address, Bytes)> {
        let min = minimum(c)?;
        let (to, input) = match c.protocol {
            Protocol::Venus => (
                self.venus,
                VenusLiquidator::liquidateCall {
                    vDebt: c.debt,
                    borrower: c.borrower,
                    repayAmount: c.repay,
                    vCollateral: c.collateral,
                    minProfit: min,
                    path: c.path.clone(),
                }
                .abi_encode(),
            ),
            Protocol::Aave => (
                self.aave,
                AaveV3Liquidator::liquidateCall {
                    collateralAsset: c.collateral,
                    debtAsset: c.debt,
                    borrower: c.borrower,
                    repayAmount: c.repay,
                    minProfit: min,
                    path: c.path.clone(),
                }
                .abi_encode(),
            ),
        };
        let tx = TxLegacy {
            chain_id: Some(self.chain_id),
            nonce,
            gas_price: c.gas_price,
            gas_limit: c
                .gas_used
                .checked_mul(6)
                .context("gas overflow")?
                .div_ceil(5),
            to: to.into(),
            input: input.into(),
            ..Default::default()
        };
        let signature = self
            .key
            .sign_hash_sync(&tx.signature_hash())
            .map_err(|_| anyhow::anyhow!("signing failed"))?;
        Ok((to, tx.into_signed(signature).encoded_2718().into()))
    }
}

fn quantity(v: &Value) -> Result<u64> {
    Ok(u64::from_str_radix(
        v.as_str()
            .and_then(|s| s.strip_prefix("0x"))
            .context("invalid quantity")?,
        16,
    )?)
}

// Keep the token amount integral even above the exact range of f64.
pub(super) fn minimum(c: &Candidate) -> Result<U256> {
    fn decimal(value: f64) -> Result<(U512, i32)> {
        let scientific = format!("{value:e}");
        let (digits, exp) = scientific.split_once('e').context("invalid amount")?;
        let fraction = digits.split_once('.').map_or(0, |(_, s)| s.len());
        Ok((
            digits.replace('.', "").parse()?,
            exp.parse::<i32>()? - fraction as i32,
        ))
    }
    let (gas, g) = decimal(c.gas_usd)?;
    let (gross, p) = decimal(c.gross_usd)?;
    let scale = U512::from(10)
        .checked_pow(U512::from(g.abs_diff(p)))
        .context("price out of range")?;
    let mut n = U512::from(c.profit) * gas;
    let mut d = gross;
    if g > p {
        n = n.checked_mul(scale).context("gas out of range")?
    } else {
        d = d.checked_mul(scale).context("gross out of range")?
    }
    let result = n.div_ceil(d);
    ensure!(result <= U512::from(U256::MAX), "minimum profit overflow");
    Ok(result.to())
}

impl Sender {
    pub(crate) fn with_notifier(mut self, notifier: Notifier) -> Self {
        self.notifier = notifier;
        self
    }

    fn report(&self, kind: Kind, id: i64, borrower: Address) {
        if self.notifier.enabled() {
            let addr = format!("{borrower:#x}");
            self.notifier.notify(
                kind,
                &format!(
                    "Send {id} {kind:?} borrower {}…{}",
                    &addr[..6],
                    &addr[addr.len() - 4..]
                ),
            );
        }
    }

    pub fn shadow(db: &Path, stop_file: &Path, limits: Limits) -> Result<Self> {
        Store::open(db)?;
        Ok(Self {
            db: db.into(),
            stop: stop_file.into(),
            limits,
            fork: None,
            notifier: Notifier::default(),
        })
    }
    pub async fn fork(
        url: &str,
        key: PrivateKeySigner,
        venus: Address,
        aave: Address,
        db: &Path,
        stop_file: &Path,
        limits: Limits,
    ) -> Result<Self> {
        let url = reqwest::Url::parse(url).map_err(|_| anyhow::anyhow!("invalid fork endpoint"))?;
        ensure!(
            matches!(url.scheme(), "http" | "https")
                && url
                    .host_str()
                    .and_then(|s| s.trim_matches(['[', ']']).parse::<std::net::IpAddr>().ok())
                    .is_some_and(|ip| ip.is_loopback()),
            "fork requires loopback"
        );
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(5))
            .build()?;
        let transport = Transport::Http(client, url);
        Self::connect(
            Fork {
                transport,
                key,
                venus,
                aave,
                chain_id: 0,
            },
            db,
            stop_file,
            limits,
        )
        .await
    }
    #[cfg(test)]
    pub(super) async fn fake(
        reply: impl Fn(Value) -> Value + Send + Sync + 'static,
        key: PrivateKeySigner,
        db: &Path,
        stop: &Path,
        limits: Limits,
    ) -> Result<Self> {
        Self::connect(
            Fork {
                transport: Transport::Fake(Box::new(reply)),
                key,
                venus: Address::ZERO,
                aave: Address::ZERO,
                chain_id: 0,
            },
            db,
            stop,
            limits,
        )
        .await
    }
    async fn connect(mut f: Fork, db: &Path, stop_file: &Path, limits: Limits) -> Result<Self> {
        ensure!(
            f.call("web3_clientVersion", json!([]))
                .await?
                .as_str()
                .is_some_and(|s| s.starts_with("anvil")),
            "fork requires anvil"
        );
        f.chain_id = quantity(&f.call("eth_chainId", json!([])).await?)?;
        let mut sender = Self::shadow(db, stop_file, limits)?;
        sender.fork = Some(f);
        sender.recover().await?;
        Ok(sender)
    }

    fn decide(
        &self,
        db: &Connection,
        c: &mut Candidate,
        head_block: u64,
        now: u64,
        prepared: Option<(&Fork, u64)>,
    ) -> Result<Result<(), Skip>> {
        let mut ctx = context(db, now, c.borrower)?;
        ctx.head_block = head_block;
        ctx.stop_file = self.stop.try_exists()?;
        if let Some((fork, nonce)) = prepared {
            let previous = db
                .query_row(
                    "SELECT gas_price, status FROM sends WHERE signer=? AND nonce=?
                 ORDER BY id DESC LIMIT 1",
                    params![fork.key.address().as_slice(), i64::try_from(nonce)?],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                )
                .optional()?;
            if let Some((price, status)) = previous {
                if status == "Released" {
                    let old = price.parse::<u128>()?;
                    let floor = old
                        .checked_add(old.div_ceil(10))
                        .context("price overflow")?;
                    let price = c.gas_price.max(floor);
                    c.gas_usd *= price as f64 / c.gas_price as f64;
                    c.gas_price = price;
                } else if !ctx.in_flight {
                    // A concurrent settlement may have consumed our sampled nonce.
                    return Ok(Err(Skip::Unavailable));
                }
            }
        }
        Ok(gate(&self.limits, c, &ctx))
    }

    pub async fn submit(&self, mut c: Candidate, head_block: u64) -> Result<Submitted> {
        let start = Instant::now();
        let mut db = match Connection::open_with_flags(
            &self.db,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
        ) {
            Ok(db) => db,
            Err(_) => return Ok(Submitted::Skipped(Skip::Unavailable)),
        };
        db.busy_timeout(Duration::from_millis(200))?;
        let mode = if self.fork.is_some() {
            SendMode::Fork
        } else {
            SendMode::Shadow
        };
        let prepared = if let Some(f) = &self.fork {
            let nonce = f.nonce().await?;
            let balance = f
                .call("eth_getBalance", json!([f.key.address(), "latest"]))
                .await?;
            let balance = balance
                .as_str()
                .and_then(|s| s.parse::<U256>().ok())
                .context("invalid balance")?;
            if f64::from(balance) * c.gas_usd / (c.gas_used as f64 * c.gas_price as f64) > 200. {
                Logger::new(&self.db.with_file_name("logs"), vec![]).log(
                    "send",
                    "balance_above_200_usd",
                    json!({}),
                    None,
                );
            }
            Some((f, nonce))
        } else {
            None
        };
        let (fork, id, raw, tx_hash) = {
            let tx = match db.transaction_with_behavior(TransactionBehavior::Immediate) {
                Ok(t) => t,
                Err(_) => return Ok(Submitted::Skipped(Skip::Unavailable)),
            };
            let now = now_ms();
            // Keep the final gate read and reservation in one writer transaction.
            let decision = self
                .decide(&tx, &mut c, head_block, now, prepared)
                .unwrap_or(Err(Skip::Unavailable));
            let id = match record(&tx, &c, now, mode, decision.err()) {
                Ok(id) => id,
                Err(_) if decision == Err(Skip::Unavailable) => {
                    return Ok(Submitted::Skipped(Skip::Unavailable));
                }
                Err(err) => return Err(err),
            };
            if let Err(reason) = decision {
                tx.commit()?;
                match reason {
                    Skip::Stop => self.notifier.notify(Kind::Stop, "STOP file present"),
                    Skip::DailyLoss => self.notifier.notify(Kind::DailyLoss, "Daily loss limit"),
                    Skip::Failures => self
                        .notifier
                        .notify(Kind::Failures, "Consecutive failure limit"),
                    _ => {}
                }
                return Ok(Submitted::Skipped(reason));
            }
            let Some((f, nonce)) = prepared else {
                tx.commit()?;
                return Ok(Submitted::Shadow);
            };
            let (to, raw) = f.sign(&c, nonce)?;
            let hash = keccak256(&raw);
            tx.execute(
                "UPDATE sends SET nonce=?,tx_hash=?,signer=?,target=?,latency_ms=? WHERE id=?",
                params![
                    i64::try_from(nonce)?,
                    hash.as_slice(),
                    f.key.address().as_slice(),
                    to.as_slice(),
                    i64::try_from(start.elapsed().as_millis())?,
                    id
                ],
            )?;
            tx.commit()?;
            (f, id, raw, hash)
        };
        let result = fork
            .call("eth_sendRawTransaction", json!([raw]))
            .await
            .and_then(|hash| {
                ensure!(hash == json!(tx_hash), "unexpected transaction hash");
                Ok(())
            });
        // A failed RPC response leaves the reservation Pending until reconciliation.
        self.report(
            if result.is_ok() {
                Kind::Sent
            } else {
                Kind::Unknown
            },
            id,
            c.borrower,
        );
        result?;
        Ok(Submitted::Sent { id, tx_hash })
    }
    async fn check(&self, id: i64, recover: bool) -> Result<Option<Status>> {
        let f = self.fork.as_ref().context("fork only")?;
        let db = Connection::open(&self.db)?;
        let (hash, target, borrower, gas, estimate, nonce) = db.query_row(
            "SELECT tx_hash,target,borrower,gas_usd,estimated_gas,nonce FROM sends
             WHERE id=? AND signer=? AND status IN ('Pending','Unknown')",
            params![id, f.key.address().as_slice()],
            |r| {
                Ok((
                    B256::new(r.get(0)?),
                    Address::new(r.get(1)?),
                    Address::new(r.get(2)?),
                    r.get::<_, f64>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, i64>(5)?,
                ))
            },
        )?;
        // Check nonce first so mining between the reads cannot hide a receipt.
        let passed = recover && f.nonce().await? > nonce.try_into()?;
        let receipt = f.call("eth_getTransactionReceipt", json!([hash])).await?;
        if receipt.is_null() {
            if passed {
                release(&db, id)?;
                return Ok(Some(Status::Released));
            }
            return Ok(None);
        }
        let used = quantity(&receipt["gasUsed"])?;
        ensure!(used > 0 && estimate > 0, "invalid gas");
        let (status, profit, loss) = match quantity(&receipt["status"])? {
            0 => (
                Status::Reverted,
                None,
                Some(gas * used as f64 / estimate as f64),
            ),
            1 => {
                let event = receipt["logs"]
                    .as_array()
                    .context("missing logs")?
                    .iter()
                    .find_map(|log| {
                        if serde_json::from_value::<Address>(log["address"].clone()).ok()? != target
                        {
                            return None;
                        }
                        let topics: Vec<B256> =
                            serde_json::from_value(log["topics"].clone()).ok()?;
                        let data: Bytes = serde_json::from_value(log["data"].clone()).ok()?;
                        LiquidationExecuted::decode_raw_log_validate(topics, &data)
                            .ok()
                            .filter(|e| e.borrower == borrower)
                    })
                    .context("missing liquidation event")?;
                (Status::Success, Some(event.profit.to_string()), None)
            }
            _ => bail!("invalid receipt status"),
        };
        let changed = db.execute(
            "UPDATE sends SET status=?,gas_used=?,profit=?,failed_gas_usd=?
             WHERE id=? AND status IN ('Pending','Unknown')",
            params![
                format!("{status:?}"),
                i64::try_from(used)?,
                profit,
                loss,
                id
            ],
        )?;
        ensure!(changed == 1, "send already resolved");
        self.report(
            if status == Status::Success {
                Kind::Success
            } else {
                Kind::Failed
            },
            id,
            borrower,
        );
        Ok(Some(status))
    }
    pub async fn settle(&self, id: i64) -> Result<Status> {
        let poll = async {
            loop {
                if let Some(status) = self.check(id, false).await? {
                    return Ok(status);
                }
                time::sleep(Duration::from_millis(250)).await;
            }
        };
        match time::timeout(Duration::from_millis(self.limits.receipt_timeout_ms), poll).await {
            Ok(result) => result,
            Err(_) => {
                ensure!(self.fork.is_some(), "fork only");
                let changed = Connection::open(&self.db)?.execute(
                    "UPDATE sends SET status='Unknown' WHERE id=? AND status IN ('Pending','Unknown')",
                    [id],
                )?;
                ensure!(changed == 1, "send already resolved");
                self.notifier
                    .notify(Kind::Unknown, &format!("Send {id} Unknown"));
                Ok(Status::Unknown)
            }
        }
    }
    pub async fn recover(&self) -> Result<()> {
        if let Some((id, _, _)) = stuck(&Connection::open(&self.db)?)? {
            self.check(id, true).await?;
        }
        Ok(())
    }
}
