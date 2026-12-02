//! Random input logs for the engine and a trace of their execution.

use proptest::prelude::*;
use rfq_example::domain::{Command, Effect, RfqEngine};
use rfq_example::protocol::*;

pub const CUSIPS: [&str; 3] = ["AAA", "BBB", "CCC"];
pub const USERS: [i32; 5] = [500, 501, 502, 499, 503];
pub const START_MS: i64 = 1_700_000_000_000;

/// One engine input.
#[derive(Debug, Clone)]
pub enum Input {
    Command(Command),
    Timer(i64),
    /// Moves the cluster clock forward.
    Advance(i64),
}

fn corr_s() -> impl Strategy<Value = Correlation> {
    "[a-z0-9-]{0,36}".prop_map(|s| Correlation::new(&s).unwrap())
}

fn cusip_s() -> impl Strategy<Value = Cusip> {
    prop_oneof![
        9 => proptest::sample::select(&CUSIPS[..]).prop_map(|c| Cusip::new(c).unwrap()),
        1 => Just(Cusip::new("ZZZ").unwrap()),
    ]
}

fn user() -> impl Strategy<Value = i32> {
    prop_oneof![
        8 => proptest::sample::select(&USERS[..3]),
        1 => proptest::sample::select(&USERS[3..]),
    ]
}

fn rfq_id() -> impl Strategy<Value = i32> {
    prop_oneof![9 => 1..=6i32, 1 => -1..=0i32, 1 => Just(i32::MAX)]
}

/// Offsets from `START_MS`; whole seconds often coincide with the clock (boundary of Req 6.1).
fn expiry_offset() -> impl Strategy<Value = i64> {
    prop_oneof![(-2..60i64).prop_map(|k| k * 1_000), -2_000..60_000i64]
}

fn price() -> impl Strategy<Value = i64> {
    90..=110i64
}

fn b() -> impl Strategy<Value = BooleanType> {
    prop_oneof![3 => Just(BooleanType::True), 1 => Just(BooleanType::False)]
}

/// A command from a small universe so that most commands hit existing RFQs.
pub fn command() -> impl Strategy<Value = Command> {
    prop_oneof![
        2 => (corr_s(), cusip_s(), b(), 0..20i32).prop_map(|(correlation, cusip, enabled, min_size)| {
            Command::AddInstrument(AddInstrument { correlation, cusip, enabled, min_size })
        }),
        1 => (corr_s(), cusip_s(), b()).prop_map(|(correlation, cusip, enabled)| {
            Command::SetInstrumentEnabledFlag(SetInstrumentEnabledFlag { correlation, cusip, enabled })
        }),
        1 => corr_s().prop_map(|correlation| Command::ListInstruments(ListInstrumentsCommand { correlation })),
        6 => (corr_s(), expiry_offset(), 0..30i64, proptest::sample::select(Side::ALL), cusip_s(), user())
            .prop_map(|(correlation, dt, quantity, requester_side, cusip, requester_user_id)| {
                // The expiry is relative to the start; the clock advances during the log.
                Command::CreateRfq(CreateRfqCommand {
                    correlation,
                    expire_time_ms: START_MS + dt,
                    quantity,
                    requester_side,
                    cusip,
                    requester_user_id,
                })
            }),
        5 => (corr_s(), rfq_id(), user(), price()).prop_map(|(correlation, rfq_id, responder_user_id, price)| {
            Command::QuoteRfq(QuoteRfqCommand { correlation, rfq_id, responder_user_id, price })
        }),
        5 => (corr_s(), rfq_id(), user(), price()).prop_map(|(correlation, rfq_id, counter_user_id, price)| {
            Command::CounterRfq(CounterRfqCommand { correlation, rfq_id, counter_user_id, price })
        }),
        4 => (corr_s(), rfq_id(), user()).prop_map(|(correlation, rfq_id, accept_user_id)| {
            Command::AcceptRfq(AcceptRfqCommand { correlation, rfq_id, accept_user_id })
        }),
        3 => (corr_s(), rfq_id(), user(), price()).prop_map(|(correlation, rfq_id, responder_user_id, price)| {
            Command::RejectRfq(RejectRfqCommand { correlation, rfq_id, responder_user_id, price })
        }),
        3 => (corr_s(), rfq_id(), user()).prop_map(|(correlation, rfq_id, cancel_user_id)| {
            Command::CancelRfq(CancelRfqCommand { correlation, rfq_id, cancel_user_id })
        }),
    ]
}

pub fn input() -> impl Strategy<Value = Input> {
    prop_oneof![
        12 => command().prop_map(Input::Command),
        2 => prop_oneof![9 => 1..=6i64, 1 => -1..=0i64, 1 => Just(i64::MAX)].prop_map(Input::Timer),
        1 => prop_oneof![(0..5i64).prop_map(|k| k * 1_000), 0..5_000i64].prop_map(Input::Advance),
    ]
}

/// A log that starts by adding AAA (enabled, min 5) so RFQs get created early.
pub fn log() -> impl Strategy<Value = Vec<Input>> {
    proptest::collection::vec(input(), 0..150).prop_map(|mut v| {
        v.insert(
            0,
            Input::Command(Command::AddInstrument(AddInstrument {
                correlation: Correlation::new("seed").unwrap(),
                cusip: Cusip::new("AAA").unwrap(),
                enabled: BooleanType::True,
                min_size: 5,
            })),
        );
        v
    })
}

/// One executed input with the state before and after.
#[derive(Debug, Clone)]
pub struct Step {
    pub pre: RfqEngine,
    pub input: Input,
    pub now: i64,
    pub effects: Vec<Effect>,
    pub post: RfqEngine,
}

/// Runs `log` on `engine` from `START_MS`.
pub fn trace_from(mut engine: RfqEngine, log: &[Input]) -> Vec<Step> {
    let mut now = START_MS;
    let mut steps = Vec::with_capacity(log.len());
    for input in log {
        let pre = engine.clone();
        let effects = match input {
            Input::Command(c) => engine.handle(c.clone(), now),
            Input::Timer(id) => engine.on_timer(*id),
            Input::Advance(dt) => {
                now += dt;
                Vec::new()
            }
        };
        steps.push(Step {
            pre,
            input: input.clone(),
            now,
            effects,
            post: engine.clone(),
        });
    }
    steps
}

pub fn trace(log: &[Input]) -> Vec<Step> {
    trace_from(RfqEngine::new(), log)
}
