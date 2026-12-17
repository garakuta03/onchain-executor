use super::*;
use crate::{
    send::{
        arm, disarm,
        tests::{actions, candidate},
    },
    stats,
};
use alloy::sol_types::SolValue;
use std::{
    os::unix::fs::PermissionsExt,
    sync::{Arc, Mutex},
};

fn temp(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("live-{name}-{}-{}", std::process::id(), now_ms()))
}

#[test]
fn key_file_is_private_external_and_redacted() -> Result<()> {
    let path = temp("key");
    let key = PrivateKeySigner::random();
    let hex = format!("{:x}", key.to_bytes());
    fs::write(&path, format!("0x{hex}\n"))?;
    for mode in [0o700, 0o640, 0o604, 0o660] {
        fs::set_permissions(&path, fs::Permissions::from_mode(mode))?;
        assert!(
            SigningKey::load(&path)
                .unwrap_err()
                .to_string()
                .contains("0600")
        );
    }
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
    let signer = SigningKey::load(&path)?;
    assert_eq!(signer.0.address(), key.address());
    assert_eq!(format!("{signer:?}"), "SigningKey([redacted])");
    assert!(
        SigningKey::read(&path, fs::metadata(&path)?.uid() ^ 1)
            .unwrap_err()
            .to_string()
            .contains("owner")
    );
    assert!(
        SigningKey::load(&Path::new(REPO_ROOT).join("bot/Cargo.toml"))
            .unwrap_err()
            .to_string()
            .contains("outside")
    );
    for bad in [
        format!("{hex}\n{hex}"),
        format!("{hex} "),
        "0".repeat(64),
        "a".repeat(63),
        "g".repeat(64),
    ] {
        fs::write(&path, bad)?;
        assert!(!format!("{:?}", SigningKey::load(&path).unwrap_err()).contains(&hex));
    }
    fs::remove_file(path)?;
    Ok(())
}

#[derive(Default)]
struct Fake {
    fail: &'static str,
    nonce: u64,
    pending: Option<u64>,
    calls: usize,
    broadcasts: usize,
    receipt: Value,
    receipt_errors: usize,
    remove_arm: Option<PathBuf>,
}
struct Harness {
    dir: PathBuf,
    key: PrivateKeySigner,
    rpc: Arc<Mutex<Fake>>,
}
impl Harness {
    fn new(name: &str) -> Self {
        Self {
            dir: temp(name),
            key: PrivateKeySigner::random(),
            rpc: Default::default(),
        }
    }
    fn db(&self) -> PathBuf {
        self.dir.join("bot.sqlite")
    }
    async fn open(&self, notifier: Notifier) -> Result<Sender> {
        let signer = self.key.address();
        let venus = Address::with_last_byte(1);
        let aave = Address::with_last_byte(2);
        let receiver = Address::with_last_byte(3);
        let rpc = self.rpc.clone();
        let reply = move |req: Value| {
            let mut s = rpc.lock().unwrap();
            let p = &req["params"];
            let result = match req["method"].as_str().unwrap() {
                "eth_chainId" => json!(if s.fail == "chain" { "0x1" } else { "0x38" }),
                "eth_getCode" => {
                    if s.fail == "empty" {
                        json!("0x")
                    } else if p[0] == json!(venus) {
                        json!("0x01")
                    } else {
                        json!("0x02")
                    }
                }
                "eth_call" => {
                    assert_eq!(p[1], "latest");
                    let data: Bytes = serde_json::from_value(p[0]["data"].clone()).unwrap();
                    let selector: [u8; 4] = data[..4].try_into().unwrap();
                    let bytes = match selector {
                        ownerCall::SELECTOR => if s.fail == "owner" && p[0]["to"] == json!(aave) {
                            receiver
                        } else {
                            signer
                        }
                        .abi_encode(),
                        profitReceiverCall::SELECTOR => if s.fail == "receiver" {
                            signer
                        } else {
                            receiver
                        }
                        .abi_encode(),
                        AavePool::ADDRESSES_PROVIDERCall::SELECTOR
                        | AaveAddressesProvider::getPriceOracleCall::SELECTOR => {
                            receiver.abi_encode()
                        }
                        AaveOracle::getAssetPriceCall::SELECTOR => {
                            U256::from(if s.fail == "price" {
                                0
                            } else {
                                50_000_000_000u64
                            })
                            .abi_encode()
                        }
                        VenusLiquidator::liquidateCall::SELECTOR => {
                            assert_eq!(p[0]["from"], json!(signer));
                            assert_eq!(p[0]["to"], json!(venus));
                            assert_eq!(p[0]["gas"], "0x1d4c0");
                            s.calls += 1;
                            if let Some(path) = s.remove_arm.take() {
                                disarm(&path).unwrap();
                            }
                            if s.fail == "simulation" {
                                return Ok(
                                    json!({"id":1,"error":"https://secret.invalid/rpc-token"}),
                                );
                            }
                            U256::from(101).abi_encode()
                        }
                        _ => panic!("unexpected call"),
                    };
                    json!(Bytes::from(bytes))
                }
                "eth_getBalance" => json!(if s.fail == "balance" {
                    "0x1"
                } else {
                    "0xde0b6b3a7640000"
                }),
                "eth_getTransactionCount" => json!(format!(
                    "{:#x}",
                    if p[1] == "pending" {
                        s.pending.unwrap_or(s.nonce)
                    } else {
                        s.nonce
                    }
                )),
                "eth_sendRawTransaction" => {
                    s.broadcasts += 1;
                    match s.fail {
                        "transport" => bail!("send transport failed"),
                        "rpc" => return Ok(json!({"id":1,"error":"rejected"})),
                        "hash_reply" => return Ok(json!({"id":1,"result":B256::ZERO})),
                        _ => {}
                    }
                    json!(keccak256(p[0].as_str().unwrap().parse::<Bytes>().unwrap()))
                }
                "eth_blockNumber" => {
                    assert!(s.calls > 0);
                    if s.fail == "head" {
                        bail!("head unavailable")
                    }
                    json!(if s.fail == "lag" { "0xc" } else { "0xa" })
                }
                "eth_getTransactionReceipt" => {
                    if s.receipt_errors > 0 {
                        s.receipt_errors -= 1;
                        if s.receipt_errors % 2 == 1 {
                            bail!("transport")
                        }
                        return Ok(json!({"id":1,"error":"temporarily unavailable"}));
                    }
                    let mut receipt = s.receipt.clone();
                    if receipt.is_object() && receipt.get("transactionHash").is_none() {
                        receipt["transactionHash"] = p[0].clone();
                    }
                    receipt
                }
                _ => panic!("unexpected request"),
            };
            Ok(json!({"id":1,"result":result}))
        };
        let chain = Chain {
            transport: Transport::Fake(Box::new(reply)),
            key: SigningKey(self.key.clone()),
            venus,
            aave,
            chain_id: 56,
        };
        let expected = Expected {
            venus: keccak256([1]),
            aave: keccak256([if self.rpc.lock().unwrap().fail == "hash" {
                3
            } else {
                2
            }]),
            receiver,
        };
        let sender = Sender::shadow(&self.db(), &self.dir.join("STOP"), Limits::default())?
            .with_notifier(notifier)
            .start_live(chain, expected)
            .await?;
        Connection::open(self.db())?
            .execute("INSERT OR REPLACE INTO send_runtime VALUES(1,'live')", [])?;
        Ok(sender)
    }
}

#[tokio::test]
async fn startup_rejects_bad_chain_contracts_and_funding() -> Result<()> {
    let h = Harness::new("checks");
    for (failure, message) in [
        ("chain", "chain ID"),
        ("empty", "no code"),
        ("hash", "Aave liquidator code hash"),
        ("owner", "Aave owner"),
        ("receiver", "profit receiver"),
        ("balance", "gas balance"),
        ("price", "BNB USD price"),
    ] {
        h.rpc.lock().unwrap().fail = failure;
        let err = h
            .open(Notifier::default())
            .await
            .err()
            .context("unexpected success")?;
        assert!(err.to_string().contains(message), "{err}");
    }
    Ok(())
}

#[tokio::test]
async fn arming_limits_resimulation_and_health() -> Result<()> {
    let h = Harness::new("arming");
    let (notify, mut alerts) = Notifier::capture();
    let sender = h.open(notify).await?;
    let store = Store::open_readonly(h.db())?;
    assert_eq!(alerts.try_recv()?.0, Kind::BalanceWarning);
    disarm(&h.dir)?;
    let send = || sender.submit(candidate(), 10);
    assert_eq!(send().await?, Submitted::Shadow);
    let rows = stats::recent_sends(&store, 1)?;
    assert_eq!(rows["sends"][0]["reason"], "not armed");
    assert_eq!(rows["sends"][0]["status"], "Shadow");
    assert_eq!(alerts.try_recv()?.0, Kind::ArmExpired);
    fs::write(h.dir.join("STOP"), "")?;
    assert_eq!(send().await?, Submitted::Skipped(Skip::Stop));
    assert_eq!(alerts.try_recv()?.0, Kind::Stop);
    fs::remove_file(h.dir.join("STOP"))?;
    arm(&h.dir)?;
    let health = stats::health(&store, now_ms())?.send;
    assert!(health.armed && health.balance_warning && !health.disabled);
    let view = serde_json::to_value(stats::overview(&store, now_ms())?)?;
    assert_eq!(view["send"]["armed"], true);
    assert_eq!(view["send"]["balance_warning"], true);
    assert_eq!(view["send"]["mode"], "本番");
    let mut c = candidate();
    c.repay = U256::from(8081);
    assert_eq!(
        sender.submit(c, 10).await?,
        Submitted::Skipped(Skip::RepayCap)
    );
    let mut c = candidate();
    c.gas_price = 3_000_000_001;
    assert_eq!(
        sender.submit(c, 10).await?,
        Submitted::Skipped(Skip::GasCap)
    );
    disarm(&h.dir)?;
    for _ in 0..2 {
        assert_eq!(send().await?, Submitted::Shadow);
    }
    assert_eq!(alerts.try_recv()?.0, Kind::ArmExpired);
    assert!(alerts.try_recv().is_err());
    arm(&h.dir)?;
    h.rpc.lock().unwrap().remove_arm = Some(h.dir.clone());
    assert_eq!(send().await?, Submitted::Shadow);
    assert_eq!(alerts.try_recv()?.0, Kind::ArmExpired);
    assert!(!stats::health(&store, now_ms())?.send.armed);
    arm(&h.dir)?;
    h.rpc.lock().unwrap().fail = "simulation";
    assert_eq!(send().await?, Submitted::Skipped(Skip::Simulation));
    let rows = stats::recent_sends(&store, 100)?;
    assert_eq!(rows["sends"][0]["reason"], "simulation_failed");
    assert_eq!(h.rpc.lock().unwrap().broadcasts, 0);
    assert_eq!(h.rpc.lock().unwrap().calls, 2);
    let logs = actions(&h.dir)?;
    let states: Vec<_> = logs
        .iter()
        .filter(|v| v["action"] == "live_arm")
        .map(|v| v["input"]["status"].as_str().unwrap())
        .collect();
    assert_eq!(
        states,
        [
            "disarmed", "armed", "disarmed", "armed", "disarmed", "armed"
        ]
    );
    assert_eq!(
        logs.iter()
            .filter(|v| v["input"]["status"] == "Shadow")
            .count(),
        1
    );
    assert!(!logs.iter().any(|v| v.to_string().contains("://")));
    let outputs = format!("{} {view} {rows}", serde_json::to_string(&health)?);
    for secret in ["rpc-token".to_string(), format!("{:x}", h.key.to_bytes())] {
        assert!(!outputs.contains(&secret));
        for entry in fs::read_dir(&h.dir)?.chain(fs::read_dir(h.dir.join("logs"))?) {
            let path = entry?.path();
            if path.is_file() {
                assert!(
                    !fs::read(path)?
                        .windows(secret.len())
                        .any(|w| w == secret.as_bytes())
                );
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn armed_success_then_restart_checks_latest_and_pending() -> Result<()> {
    let h = Harness::new("success");
    arm(&h.dir)?;
    let sender = h.open(Notifier::default()).await?;
    let mut c = candidate();
    c.gas_price = 3_000_000_000;
    c.repay = U256::from(8080);
    let Submitted::Sent { id, .. } = sender.submit(c, 10).await? else {
        panic!("not sent")
    };
    let data = (
        Address::ZERO,
        Address::ZERO,
        U256::ONE,
        U256::ONE,
        U256::ONE,
        U256::from(42),
    )
        .abi_encode();
    h.rpc.lock().unwrap().receipt = json!({"status":"0x1","gasUsed":"0x1234","logs":[{
        "address":Address::with_last_byte(1),"topics":[LiquidationExecuted::SIGNATURE_HASH,B256::ZERO],"data":Bytes::from(data)}]});
    h.rpc.lock().unwrap().receipt_errors = 2;
    assert_eq!(sender.settle(id).await?, Status::Success);
    let store = Store::open_readonly(h.db())?;
    assert_eq!(stats::recent_sends(&store, 1)?["sends"][0]["profit"], "42");
    for (latest, pending, blocked) in [(0, 0, true), (2, 2, true), (1, 2, true), (1, 1, false)] {
        h.rpc.lock().unwrap().nonce = latest;
        h.rpc.lock().unwrap().pending = Some(pending);
        let (notify, mut alerts) = Notifier::capture();
        let sender = h.open(notify).await?;
        assert_eq!(stats::health(&store, now_ms())?.send.disabled, blocked);
        if blocked {
            assert_eq!(alerts.try_recv()?.0, Kind::BalanceWarning);
            assert_eq!(alerts.try_recv()?.0, Kind::Reconciliation);
            assert_eq!(sender.submit(candidate(), 10).await?, Submitted::Shadow);
        }
    }
    assert_eq!(h.rpc.lock().unwrap().broadcasts, 1);
    Ok(())
}

#[tokio::test]
async fn failed_live_broadcast_never_retries_or_falls_back() -> Result<()> {
    // Rpc::attempt also traps any submission via the public read pool.
    for failure in ["transport", "rpc", "hash_reply"] {
        let h = Harness::new(failure);
        arm(&h.dir)?;
        h.rpc.lock().unwrap().fail = failure;
        let sender = h.open(Notifier::default()).await?;
        let result = BROADCAST_SEEN
            .scope(std::cell::Cell::new(false), sender.submit(candidate(), 10))
            .await;
        assert!(result.is_err());
        let store = Store::open_readonly(h.db())?;
        assert_eq!(
            store
                .connection()
                .query_row("SELECT status FROM sends", [], |r| r.get::<_, String>(0))?,
            "Unknown"
        );
        assert_eq!(
            sender.submit(candidate(), 10).await?,
            Submitted::Skipped(Skip::InFlight)
        );
        drop(sender);
        let restarted = h.open(Notifier::default()).await?;
        assert_eq!(restarted.submit(candidate(), 10).await?, Submitted::Shadow);
        assert_eq!(h.rpc.lock().unwrap().broadcasts, 1);
    }
    Ok(())
}

#[tokio::test]
async fn interrupted_broadcast_requires_release_even_with_late_receipt() -> Result<()> {
    let h = Harness::new("interrupt");
    arm(&h.dir)?;
    {
        let sender = h.open(Notifier::default()).await?;
        let mut submit = Box::pin(sender.submit(candidate(), 10));
        assert!(futures_util::poll!(&mut submit).is_pending());
        assert_eq!(h.rpc.lock().unwrap().broadcasts, 1);
    }
    let store = Store::open(h.db())?;
    let (id, _, _) = store.unresolved_send()?.unwrap();
    let status = || {
        store
            .connection()
            .query_row("SELECT status FROM sends WHERE id=?", [id], |r| {
                r.get::<_, String>(0)
            })
    };
    assert_eq!(status()?, "Pending");
    {
        let mut rpc = h.rpc.lock().unwrap();
        rpc.nonce = 1;
        rpc.receipt = json!({"status":"0x0","gasUsed":"0x1234"});
    }
    for _ in 0..2 {
        let sender = h.open(Notifier::default()).await?;
        assert_eq!(status()?, "Unknown");
        assert!(stats::health(&store, now_ms())?.send.disabled);
        assert_eq!(sender.submit(candidate(), 10).await?, Submitted::Shadow);
        // A restart still needs the operator, even though the receipt exists.
        assert_eq!(sender.recheck().await?, None);
        assert_eq!(status()?, "Unknown");
    }
    assert!(store.release_send(id).is_err());
    let sender = h.open(Notifier::default()).await?;
    sender
        .chain
        .as_ref()
        .unwrap()
        .transport
        .release(store.connection(), true)
        .await?;
    let ctx = context(store.connection(), now_ms(), Address::ZERO, Address::ZERO)?;
    assert_eq!(ctx.consecutive_failures, 1);
    assert_eq!(ctx.failed_gas_usd, 2.5 * 4660. / 100000.);
    let _sender = h.open(Notifier::default()).await?;
    assert_eq!(status()?, "Reverted");
    assert!(!stats::health(&store, now_ms())?.send.disabled);
    assert_eq!(h.rpc.lock().unwrap().broadcasts, 1);
    Ok(())
}

#[tokio::test]
async fn unknown_send_resolves_from_a_late_receipt_while_running() -> Result<()> {
    let h = Harness::new("recheck");
    arm(&h.dir)?;
    let sender = h.open(Notifier::default()).await?;
    let Submitted::Sent { id, .. } = sender.submit(candidate(), 10).await? else {
        panic!("not sent")
    };
    let store = Store::open(h.db())?;
    let reverted = json!({"status":"0x0","gasUsed":"0x1234"});
    h.rpc.lock().unwrap().receipt = reverted;
    // A pending send belongs to `settle`.
    assert_eq!(sender.recheck().await?, None);
    h.rpc.lock().unwrap().receipt = Value::Null;
    records::unknown(store.connection(), &sender.logger, id)?;
    h.rpc.lock().unwrap().nonce = 1;
    assert_eq!(sender.recheck().await?, None);
    assert!(store.unresolved_send()?.is_some());
    h.rpc.lock().unwrap().receipt = json!({"status":"0x0","gasUsed":"0x1234"});
    assert_eq!(sender.recheck().await?, Some(Status::Reverted));
    assert!(store.unresolved_send()?.is_none());
    assert_eq!(sender.recheck().await?, None);
    assert_eq!(h.rpc.lock().unwrap().broadcasts, 1);
    Ok(())
}

#[tokio::test]
async fn pending_without_receipt_requires_manual_release_even_if_nonce_passed() -> Result<()> {
    let h = Harness::new("unknown");
    arm(&h.dir)?;
    let sender = h.open(Notifier::default()).await?;
    let Submitted::Sent { id, .. } = sender.submit(candidate(), 10).await? else {
        panic!()
    };
    h.rpc.lock().unwrap().nonce = 1;
    let store = Store::open(h.db())?;
    for _ in 0..2 {
        let sender = h.open(Notifier::default()).await?;
        assert_eq!(sender.submit(candidate(), 10).await?, Submitted::Shadow);
        assert!(stats::health(&store, now_ms())?.send.disabled);
        assert_eq!(
            store
                .connection()
                .query_row("SELECT status FROM sends WHERE id=?", [id], |r| r
                    .get::<_, String>(0))?,
            "Unknown"
        );
    }
    let rpc = &sender.chain.as_ref().unwrap().transport;
    let db = store.connection();
    assert!(rpc.rebaseline(db, h.key.address(), true).await.is_err());
    assert!(rpc.release(db, false).await.is_err());
    h.rpc.lock().unwrap().nonce = 0;
    assert!(rpc.release(db, true).await.is_err());
    h.rpc.lock().unwrap().nonce = 1;
    h.rpc.lock().unwrap().receipt_errors = 1;
    assert!(rpc.release(db, true).await.is_err());
    assert!(stuck(db)?.is_some());
    rpc.release(db, true).await?;
    let ctx = context(db, now_ms(), Address::ZERO, Address::ZERO)?;
    assert_eq!(ctx.consecutive_failures, 1);
    assert_eq!(ctx.failed_gas_usd, 3.);
    let logs = actions(&h.dir)?;
    for status in ["Pending", "Unknown", "Reverted"] {
        assert_eq!(
            logs.iter()
                .filter(|v| v["input"]["id"] == id && v["input"]["status"] == status)
                .count(),
            1
        );
    }
    let _sender = h.open(Notifier::default()).await?;
    assert!(!stats::health(&store, now_ms())?.send.disabled);
    Ok(())
}

#[tokio::test]
#[ignore = "requires NodeReal archive, Anvil and Foundry artifacts"]
async fn armed_anvil_fork() -> Result<()> {
    use crate::fork::{Fixture, prepare, quantity};
    for protocol in [Protocol::Venus, Protocol::Aave] {
        let Fixture {
            child: _child,
            dir,
            rpc,
            url,
            key,
            target,
            other,
            receiver,
            candidate,
        } = prepare(protocol, true).await?;
        let (venus, aave) = match protocol {
            Protocol::Venus => (target, other),
            Protocol::Aave => (other, target),
        };
        let hash = async |to: Address| -> Result<B256> {
            let code: Bytes =
                serde_json::from_value(rpc.call("eth_getCode", json!([to, "latest"])).await?)?;
            Ok(keccak256(code))
        };
        let expected = Expected {
            venus: hash(venus).await?,
            aave: hash(aave).await?,
            receiver,
        };
        // Historical fixtures can be larger than today's live caps.
        let limits = Limits {
            max_repay_usd: 1e12,
            max_gas_gwei: 100.,
            ..Default::default()
        };
        let db = dir.join("bot.sqlite");
        let mut sender =
            Sender::fork(&url, key, venus, aave, &db, &dir.join("STOP"), limits).await?;
        let chain = sender.chain.take().unwrap();
        let sender = sender.start_live(chain, expected).await?;
        let head = quantity(&rpc, "eth_blockNumber").await?;
        assert_eq!(
            sender.submit(candidate.clone(), head).await?,
            Submitted::Shadow
        );
        arm(&dir)?;
        let Submitted::Sent { id, .. } = sender.submit(candidate, head).await? else {
            bail!("armed send skipped")
        };
        assert_eq!(sender.settle(id).await?, Status::Success);
        assert_eq!(
            stats::recent_sends(&Store::open_readonly(db)?, 1)?["sends"][0]["mode"],
            "live"
        );
    }
    Ok(())
}

#[test]
fn invalid_endpoints_never_echo_secrets() {
    for raw in [
        "ftp://secret.invalid",
        "https://secret.invalid,https://two.invalid",
        "https://secret.invalid https://two.invalid",
        "secret",
    ] {
        let err = parse_endpoint(raw).err().unwrap();
        assert!(err.to_string().contains("SEND_RPC_URL"));
        assert!(!format!("{err:?}").contains("secret"));
    }
}

#[test]
fn repay_cap_preserves_one_token_unit_above_float_precision() {
    let mut c = candidate();
    c.profit = U256::from(10).pow(U256::from(18));
    c.repay = c.profit * U256::from(80);
    assert_eq!(live_caps(&Limits::default(), &c), Ok(()));
    c.repay += U256::ONE;
    assert_eq!(live_caps(&Limits::default(), &c), Err(Skip::RepayCap));
}

#[tokio::test]
async fn final_head_after_simulation_blocks_stale_or_unverifiable_send() -> Result<()> {
    let h = Harness::new("final-head");
    let sender = h.open(Notifier::default()).await?;
    arm(&h.dir)?;
    h.rpc.lock().unwrap().fail = "lag";
    assert_eq!(
        sender.submit(candidate(), 10).await?,
        Submitted::Skipped(Skip::Lag)
    );
    h.rpc.lock().unwrap().fail = "";
    let sample = std::cell::Cell::new(10);
    assert_eq!(
        sender
            .submit_with_head(candidate(), || sample.replace(12))
            .await?,
        Submitted::Skipped(Skip::Lag)
    );
    h.rpc.lock().unwrap().fail = "head";
    assert!(sender.submit(candidate(), 10).await.is_err());
    assert_eq!(h.rpc.lock().unwrap().broadcasts, 0);
    Ok(())
}

#[tokio::test]
async fn release_validates_receipt_and_baseline_is_scoped_to_last_send() -> Result<()> {
    let h = Harness::new("baseline");
    let sender = h.open(Notifier::default()).await?;
    arm(&h.dir)?;
    let Submitted::Sent { id, tx_hash } = sender.submit(candidate(), 10).await? else {
        panic!()
    };
    let store = Store::open(h.db())?;
    let db = store.connection();
    let rpc = &sender.chain.as_ref().unwrap().transport;
    let signer = h.key.address();
    h.rpc.lock().unwrap().nonce = 1;
    h.rpc.lock().unwrap().receipt =
        json!({"transactionHash":B256::ZERO,"status":"0x0","gasUsed":"0x10"});
    assert!(rpc.release(db, true).await.is_err());
    assert!(stuck(db)?.is_some());
    let data = (
        Address::ZERO,
        Address::ZERO,
        U256::ONE,
        U256::ONE,
        U256::ONE,
        U256::from(99),
    )
        .abi_encode();
    h.rpc.lock().unwrap().receipt = json!({"transactionHash":tx_hash,"status":"0x1","gasUsed":"0x1234","logs":[{
        "address":Address::with_last_byte(1),"topics":[LiquidationExecuted::SIGNATURE_HASH,B256::ZERO],"data":Bytes::from(data)}]});
    rpc.release(db, true).await?;
    assert!(db.query_row(
        "SELECT status='Success' AND profit='99' AND failed_gas_usd IS NULL FROM sends WHERE id=?",
        [id],
        |r| r.get::<_, bool>(0)
    )?);
    h.rpc.lock().unwrap().nonce = 3;
    assert!(h.open(Notifier::default()).await?.live.unwrap().disabled);
    assert!(rpc.rebaseline(db, signer, false).await.is_err());
    h.rpc.lock().unwrap().pending = Some(4);
    assert!(rpc.rebaseline(db, signer, true).await.is_err());
    assert_eq!(expected_nonce(db, signer)?, Some((id, 1)));
    h.rpc.lock().unwrap().pending = None;
    rpc.rebaseline(db, signer, true).await?;
    assert_eq!(expected_nonce(db, signer)?, Some((id, 3)));
    let restarted = h.open(Notifier::default()).await?;
    assert!(!restarted.live.as_ref().unwrap().disabled);
    let mut c = candidate();
    c.borrower = Address::with_last_byte(4);
    let Submitted::Sent { id: next, .. } = restarted.submit(c, 10).await? else {
        panic!()
    };
    h.rpc.lock().unwrap().receipt = json!({"status":"0x0","gasUsed":"0x10"});
    assert_eq!(restarted.settle(next).await?, Status::Reverted);
    assert_eq!(expected_nonce(db, signer)?, Some((next, 4)));
    h.rpc.lock().unwrap().nonce = 2;
    assert!(rpc.rebaseline(db, signer, true).await.is_err());
    Ok(())
}
