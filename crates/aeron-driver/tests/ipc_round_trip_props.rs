//! IPC publication round-trip through an embedded INVOKER-mode driver (Req 11.4).

mod common;

use std::cell::RefCell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use aeron_agrona::AgentInvoker;
use aeron_client::{Aeron, Context, FragmentAssembler, Header, OfferResult};
use aeron_driver::config::prop as driver_prop;
use aeron_driver::DriverConductor;
use proptest::prelude::*;

const STREAM_ID: i32 = 1001;

static CASE: AtomicUsize = AtomicUsize::new(0);

/// Embedded driver whose conductor only runs when the test invokes it.
struct InvokerDriver {
    invoker: Arc<Mutex<AgentInvoker<DriverConductor>>>,
    dir: std::path::PathBuf,
}

impl InvokerDriver {
    fn start() -> Self {
        let name = format!("ipc-rt-{}", CASE.fetch_add(1, Ordering::Relaxed));
        let config = common::config(&name, &[(driver_prop::THREADING_MODE, "INVOKER")]);
        let dir = config.aeron_dir.clone();
        let mut invoker = AgentInvoker::new(
            DriverConductor::new(config).unwrap(),
            Box::new(|e| eprintln!("driver: {e}")),
        );
        invoker.start();
        Self {
            invoker: Arc::new(Mutex::new(invoker)),
            dir,
        }
    }

    fn invoke_fn(&self) -> Arc<dyn Fn() -> usize + Send + Sync> {
        let invoker = Arc::clone(&self.invoker);
        Arc::new(move || invoker.lock().unwrap().invoke().max(0) as usize)
    }
}

impl Drop for InvokerDriver {
    fn drop(&mut self) {
        self.invoker.lock().unwrap().close();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Publishes `messages` and returns what the subscription received, with driver and client
/// conductors both running inline on this thread.
fn round_trip(messages: &[Vec<u8>], exclusive: bool) -> Vec<Vec<u8>> {
    let driver = InvokerDriver::start();
    let invoke_driver = driver.invoke_fn();
    let mut ctx = Context::new(&driver.dir);
    ctx.use_conductor_agent_invoker = true;
    ctx.driver_agent_invoker = Some(Arc::clone(&invoke_driver));
    ctx.driver_timeout = Duration::from_secs(5);
    let aeron = Aeron::connect(ctx).unwrap();

    let subscription = aeron.add_subscription("aeron:ipc", STREAM_ID).unwrap();
    let mut exclusive_pub = None;
    let mut shared_pub = None;
    if exclusive {
        exclusive_pub = Some(
            aeron
                .add_exclusive_publication("aeron:ipc", STREAM_ID)
                .unwrap(),
        );
    } else {
        shared_pub = Some(aeron.add_publication("aeron:ipc", STREAM_ID).unwrap());
    }
    let mut offer = |m: &[u8]| match (&mut exclusive_pub, &shared_pub) {
        (Some(p), _) => p.offer(m).unwrap(),
        (_, Some(p)) => p.offer(m).unwrap(),
        _ => unreachable!(),
    };

    let received = RefCell::new(Vec::new());
    let mut assembler =
        FragmentAssembler::new(|b: &[u8], _: &Header<'_>| received.borrow_mut().push(b.to_vec()));
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut next = 0;
    while received.borrow().len() < messages.len() {
        assert!(Instant::now() < deadline, "round trip timed out");
        invoke_driver();
        aeron.conductor_invoke();
        if next < messages.len() {
            match offer(&messages[next]) {
                OfferResult::Position(_) => next += 1,
                // Not yet connected or flow-limited by the subscriber: keep servicing.
                OfferResult::NotConnected
                | OfferResult::BackPressured
                | OfferResult::AdminAction => {}
                other => panic!("unexpected offer result {other:?}"),
            }
        }
        subscription.poll(|b, h| assembler.on_fragment(b, h), 16);
    }
    drop(assembler);
    drop((exclusive_pub, shared_pub, subscription, aeron));
    received.into_inner()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: aeron-rust-port, Property 10: For all message sequences published via an
    // IPC_Publication, a Subscription on the same channel and stream id receives a message
    // sequence equal to the published sequence.
    #[test]
    fn ipc_publication_round_trip(
        // Lengths span empty, single-frame and multi-fragment (MTU 1408) messages; the total
        // can exceed the term window so back pressure is exercised.
        messages in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..4000), 0..40),
        exclusive in any::<bool>(),
    ) {
        prop_assert_eq!(round_trip(&messages, exclusive), messages);
    }
}
