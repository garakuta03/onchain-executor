use crate::{
    abi::{AaveDataProvider, AavePool, VToken, VenusComptroller},
    rpc::{Rpc, RpcError},
    trial::{At, State},
};
use alloy::{
    primitives::{Address, Bytes, address},
    sol,
    sol_types::SolCall,
};
use anyhow::{Context, Result, anyhow};
use futures_util::{StreamExt, future::maybe_done, stream};
use std::{
    collections::HashMap,
    future::{Future, poll_fn},
    sync::Mutex,
    task::Poll,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::{Instant, timeout_at},
};

pub(crate) const MULTICALL3: Address = address!("0xcA11bde05977b3631167028862bE2a173976CA11");
const MAX_CALLDATA: usize = 256 * 1024;
const HEADER_BYTES: usize = 68;
const ENTRY_BYTES: usize = 160;
pub(crate) const MAX_CONCURRENT: usize = 8;
pub(crate) const HEAVY_LIMIT: usize = 80;
const LIGHT_LIMIT: usize = 500;
const METADATA_BLOCKS: u64 = 256;
const DEADLINE: &str = "multicall deadline elapsed";

sol! {
    struct Call3 { address target; bool allowFailure; bytes callData; }
    struct CallResult { bool success; bytes returnData; }
    function aggregate3(Call3[] calls) returns (CallResult[]);
}

type Reply = oneshot::Sender<Result<Bytes, String>>;
type Key = (Address, Bytes);
type Request = (Key, Reply);
type Batch = Vec<(Call3, Vec<Reply>)>;

#[derive(Default)]
pub(crate) struct MetadataCache(Mutex<HashMap<Key, (u64, Bytes)>>);

pub(super) struct Calls<'a> {
    pending: mpsc::UnboundedSender<Request>,
    metadata: &'a MetadataCache,
    block: u64,
}

pub(super) async fn read<C: SolCall>(
    calls: &Calls<'_>,
    target: Address,
    call: C,
) -> Result<C::Return> {
    let data = request(calls, (target, call.abi_encode().into()))
        .await
        .with_context(|| C::SIGNATURE)?;
    C::abi_decode_returns_validate(&data).with_context(|| C::SIGNATURE)
}

pub(super) async fn metadata<C: SolCall>(
    calls: &Calls<'_>,
    target: Address,
    call: C,
) -> Result<C::Return> {
    let key = (target, Bytes::from(call.abi_encode()));
    let cached = calls
        .metadata
        .0
        .lock()
        .unwrap()
        .get(&key)
        .filter(|(block, _)| calls.block >= *block && calls.block - *block < METADATA_BLOCKS)
        .map(|(_, data)| data.clone());
    if let Some(data) = cached {
        return C::abi_decode_returns_validate(&data).with_context(|| C::SIGNATURE);
    }
    let data = request(calls, key.clone())
        .await
        .with_context(|| C::SIGNATURE)?;
    let value = C::abi_decode_returns_validate(&data).with_context(|| C::SIGNATURE)?;
    let mut cache = calls.metadata.0.lock().unwrap();
    let entry = cache
        .entry(key)
        .or_insert_with(|| (calls.block, data.clone()));
    if entry.0 <= calls.block {
        *entry = (calls.block, data);
    }
    Ok(value)
}

async fn request(calls: &Calls<'_>, key: Key) -> Result<Bytes> {
    let (send, receive) = oneshot::channel();
    calls
        .pending
        .send((key, send))
        .map_err(|_| anyhow!("multicall stopped"))?;
    receive
        .await
        .context("multicall stopped")?
        .map_err(|error| anyhow!("{error}"))
}

// Visit every future in each round, including when their next read depends
// on the same deduplicated reply. Keep completed outputs in input order.
pub(super) async fn gather<F: Future>(work: impl IntoIterator<Item = F>) -> Vec<F::Output> {
    let mut work: Vec<_> = work
        .into_iter()
        .map(|future| Box::pin(maybe_done(future)))
        .collect();
    poll_fn(|cx| {
        let mut ready = true;
        for future in &mut work {
            ready &= future.as_mut().poll(cx).is_ready();
        }
        if ready {
            Poll::Ready(
                work.iter_mut()
                    .map(|future| future.as_mut().take_output().unwrap())
                    .collect(),
            )
        } else {
            Poll::Pending
        }
    })
    .await
}

// Poll all account futures before dispatching the reads they currently need.
// The next round starts when their replies unlock further reads.
pub(super) async fn run<'a, T, F>(
    rpc: &'a Rpc,
    block: u64,
    deadline: Option<Instant>,
    work: impl FnOnce(Calls<'a>) -> F,
) -> T
where
    F: Future<Output = T>,
{
    run_at(rpc, At::Block(block), deadline, work).await
}

pub(super) async fn run_at<'a, T, F>(
    rpc: &'a Rpc,
    at: At,
    deadline: Option<Instant>,
    work: impl FnOnce(Calls<'a>) -> F,
) -> T
where
    F: Future<Output = T>,
{
    let block = at.block();
    let (calls, mut pending) = mpsc::unbounded_channel();
    // Poll every borrower before sending the next round.
    let work = tokio::task::unconstrained(work(Calls {
        pending: calls.clone(),
        metadata: &rpc.multicall_metadata,
        block,
    }));
    tokio::pin!(work);
    loop {
        let first = tokio::select! {
            biased;
            result = &mut work => return result,
            request = pending.recv() => request.expect("sender is held open"),
        };
        let mut entries = Vec::<(Key, Vec<Reply>)>::new();
        let mut indexes = HashMap::<Key, usize>::new();
        for (key, reply) in
            std::iter::once(first).chain(std::iter::from_fn(|| pending.try_recv().ok()))
        {
            let index = *indexes.entry(key.clone()).or_insert_with(|| {
                entries.push((key, Vec::new()));
                entries.len() - 1
            });
            entries[index].1.push(reply);
        }
        let (heavy, light): (Vec<_>, Vec<_>) = entries.into_iter().partition(|((_, data), _)| {
            matches!(data.get(..4), Some(selector) if selector == VenusComptroller::getAccountLiquidityCall::SELECTOR
                || selector == AavePool::getUserAccountDataCall::SELECTOR
                || (deadline.is_some() && (selector == VToken::getAccountSnapshotCall::SELECTOR
                    || selector == AaveDataProvider::getUserReserveDataCall::SELECTOR)))
        });
        let batches = batches(heavy, HEAVY_LIMIT)
            .into_iter()
            .map(|batch| (batch, true))
            .chain(
                batches(light, LIGHT_LIMIT)
                    .into_iter()
                    .map(|batch| (batch, false)),
            );
        stream::iter(batches)
            .for_each_concurrent(MAX_CONCURRENT, |(batch, heavy)| async move {
                dispatch(rpc, at, deadline, batch, true, heavy).await;
            })
            .await;
    }
}

fn batches(entries: Vec<(Key, Vec<Reply>)>, limit: usize) -> Vec<Batch> {
    let mut batches = Vec::new();
    let mut batch = Vec::new();
    let mut size = HEADER_BYTES;
    for ((target, data), replies) in entries {
        let entry_size = ENTRY_BYTES + data.len().next_multiple_of(32);
        if entry_size + HEADER_BYTES > MAX_CALLDATA {
            answer(
                replies,
                Err("multicall entry exceeds calldata limit".into()),
            );
            continue;
        }
        if batch.len() == limit || size + entry_size > MAX_CALLDATA {
            batches.push(std::mem::take(&mut batch));
            size = HEADER_BYTES;
        }
        size += entry_size;
        batch.push((
            Call3 {
                target,
                allowFailure: true,
                callData: data,
            },
            replies,
        ));
    }
    if !batch.is_empty() {
        batches.push(batch);
    }
    batches
}

fn answer(replies: Vec<Reply>, result: Result<Bytes, String>) {
    for reply in replies {
        let _ = reply.send(result.clone());
    }
}

async fn dispatch(
    rpc: &Rpc,
    at: At,
    deadline: Option<Instant>,
    batch: Batch,
    retry_single: bool,
    heavy: bool,
) {
    if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
        for (_, replies) in batch {
            answer(replies, Err(DEADLINE.into()));
        }
        return;
    }
    let call = async {
        let _slot = rpc
            .multicall_slots
            .acquire()
            .await
            .expect("multicall semaphore is open");
        let state = State { rpc, at };
        let calls = batch.iter().map(|(call, _)| call.clone()).collect();
        if heavy {
            state.aggregate_heavy(calls).await
        } else {
            state.aggregate(calls).await
        }
    };
    let result = if let Some(deadline) = deadline {
        match timeout_at(deadline, call).await {
            Ok(result) if Instant::now() < deadline => result,
            _ => {
                rpc.record_multicall_timeout(at.block(), batch.len());
                for (_, replies) in batch {
                    answer(replies, Err(DEADLINE.into()));
                }
                return;
            }
        }
    } else {
        call.await
    };
    let count = batch.len();
    let (mut failed, error) = match result {
        Ok(results) => {
            let mut failed = Vec::new();
            for ((call, replies), result) in batch.into_iter().zip(results) {
                if result.success {
                    answer(replies, Ok(result.returnData));
                } else {
                    failed.push((call, replies));
                }
            }
            (failed, "multicall subcall failed".to_owned())
        }
        Err(error) if can_split(&error) => {
            let mut selectors = std::collections::BTreeMap::<String, usize>::new();
            for (call, _) in &batch {
                let selector = call
                    .callData
                    .iter()
                    .take(4)
                    .map(|b| format!("{b:02x}"))
                    .collect();
                *selectors.entry(selector).or_default() += 1;
            }
            rpc.record_multicall_split(at.block(), heavy, selectors, &format!("{error:#}"));
            (batch, format!("{error:#}"))
        }
        Err(error) => {
            let message = format!("{error:#}");
            for (_, replies) in batch {
                answer(replies, Err(message.clone()));
            }
            return;
        }
    };
    match failed.len() {
        0 => {}
        1 if count == 1 && !retry_single => answer(failed.pop().unwrap().1, Err(error)),
        1 => Box::pin(dispatch(rpc, at, deadline, failed, false, heavy)).await,
        _ => {
            let right = failed.split_off(failed.len() / 2);
            Box::pin(dispatch(rpc, at, deadline, failed, false, heavy)).await;
            Box::pin(dispatch(rpc, at, deadline, right, false, heavy)).await;
        }
    }
}

fn can_split(error: &anyhow::Error) -> bool {
    match error.downcast_ref::<RpcError>() {
        Some(RpcError::Range | RpcError::Revert(_)) => true,
        Some(RpcError::Other(message)) => {
            let message = message.to_ascii_lowercase();
            [
                "out of gas",
                "gas required exceeds allowance",
                "exceeds block gas limit",
                "exceeds gas cap",
                "gas limit exceeded",
            ]
            .iter()
            .any(|reason| message.contains(reason))
        }
        _ => false,
    }
}
