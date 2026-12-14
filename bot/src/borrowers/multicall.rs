use crate::{abi::read_raw, rpc::Rpc};
use alloy::{
    primitives::{Address, Bytes, address},
    sol,
    sol_types::SolCall,
};
use anyhow::{Context, Result, anyhow, ensure};
use futures_util::future::{join_all, maybe_done};
use std::{
    collections::HashMap,
    future::{Future, poll_fn},
    task::Poll,
};
use tokio::sync::{mpsc, oneshot};

pub(crate) const MULTICALL3: Address = address!("0xcA11bde05977b3631167028862bE2a173976CA11");
const MAX_CALLDATA: usize = 256 * 1024;
const HEADER_BYTES: usize = 68;
const ENTRY_BYTES: usize = 160;

sol! {
    struct Call3 { address target; bool allowFailure; bytes callData; }
    struct CallResult { bool success; bytes returnData; }
    function aggregate3(Call3[] calls) returns (CallResult[]);
}

type Reply = oneshot::Sender<Result<Bytes, String>>;
type Request = (Address, Bytes, Reply);
pub(super) type Calls = mpsc::UnboundedSender<Request>;

pub(super) async fn read<C: SolCall>(calls: &Calls, target: Address, call: C) -> Result<C::Return> {
    let (send, receive) = oneshot::channel();
    calls
        .send((target, call.abi_encode().into(), send))
        .map_err(|_| anyhow!("multicall stopped"))?;
    let data = receive
        .await
        .context("multicall stopped")?
        .map_err(|error| anyhow!("{error}"))
        .with_context(|| C::SIGNATURE)?;
    C::abi_decode_returns_validate(&data).with_context(|| C::SIGNATURE)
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
pub(super) async fn run<T, F>(rpc: &Rpc, block: u64, work: impl FnOnce(Calls) -> F) -> T
where
    F: Future<Output = T>,
{
    let (calls, mut pending) = mpsc::unbounded_channel();
    // Queue a complete round even when many ready replies would exhaust Tokio's
    // cooperative budget. The RPC round itself still yields normally.
    let work = tokio::task::unconstrained(work(calls.clone()));
    tokio::pin!(work);
    loop {
        let first = tokio::select! {
            biased;
            result = &mut work => return result,
            request = pending.recv() => request.expect("sender is held open"),
        };
        let mut unique = HashMap::<_, Vec<_>>::new();
        let (target, data, reply) = first;
        unique.entry((target, data)).or_default().push(reply);
        while let Ok((target, data, reply)) = pending.try_recv() {
            unique.entry((target, data)).or_default().push(reply);
        }

        let mut batches = Vec::new();
        let mut batch = Vec::new();
        let mut size = HEADER_BYTES;
        for ((target, data), replies) in unique {
            let entry_size = ENTRY_BYTES + data.len().next_multiple_of(32);
            if entry_size + HEADER_BYTES > MAX_CALLDATA {
                for reply in replies {
                    let _ = reply.send(Err("multicall entry exceeds calldata limit".into()));
                }
                continue;
            }
            if size + entry_size > MAX_CALLDATA {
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
        join_all(batches.into_iter().map(|batch| dispatch(rpc, block, batch))).await;
    }
}

async fn dispatch(rpc: &Rpc, block: u64, batch: Vec<(Call3, Vec<Reply>)>) {
    let (calls, replies): (Vec<_>, Vec<_>) = batch.into_iter().unzip();
    let result = aggregate(rpc, block, calls).await;
    match result {
        Ok(results) => {
            for (result, replies) in results.into_iter().zip(replies) {
                let result = if result.success {
                    Ok(result.returnData)
                } else {
                    Err("multicall subcall failed".into())
                };
                for reply in replies {
                    let _ = reply.send(result.clone());
                }
            }
        }
        Err(error) => {
            let message = format!("{error:#}");
            for reply in replies.into_iter().flatten() {
                let _ = reply.send(Err(message.clone()));
            }
        }
    }
}

async fn aggregate(rpc: &Rpc, block: u64, calls: Vec<Call3>) -> Result<Vec<CallResult>> {
    let count = calls.len();
    let data = aggregate3Call { calls }.abi_encode();
    debug_assert!(data.len() <= MAX_CALLDATA);
    let bytes = read_raw(rpc, MULTICALL3, block, data).await?;
    let results =
        aggregate3Call::abi_decode_returns_validate(&bytes).context("invalid aggregate3 result")?;
    ensure!(results.len() == count, "aggregate3 result count mismatch");
    Ok(results)
}
