//! The admin REPL's logic (port of the upstream `admin` CLI commands): parsing command lines into
//! RFQ messages and formatting egress for the terminal. Pure, so it is tested without a cluster.

use crate::protocol::{
    AcceptRfqCommand, AddInstrument, BooleanType, CancelRfqCommand, Correlation, CounterRfqCommand,
    CreateRfqCommand, Cusip, ListInstrumentsCommand, Message, QuoteRfqCommand, RejectRfqCommand,
    SetInstrumentEnabledFlag, Side,
};

/// Default RFQ lifetime of `rfq-create`, as upstream.
pub const DEFAULT_EXPIRE_SECONDS: i64 = 30;

/// All commands, one per line.
pub const USAGE: &str = "\
commands:
  instrument-add <cusip> <min-size> [true|false]   add or replace an instrument (enabled by default)
  instrument-enable <cusip>                        enable an instrument
  instrument-disable <cusip>                       disable an instrument (cancels its live RFQs)
  instrument-list                                  list instruments
  rfq-create <cusip> <quantity> <buy|sell> [expire-seconds]   create an RFQ (expires in 30 s by default)
  rfq-quote <rfq-id> <price>                       quote an RFQ
  rfq-counter <rfq-id> <price>                     propose a new price
  rfq-accept <rfq-id>                              accept the current price
  rfq-reject <rfq-id>                              reject the current price
  rfq-cancel <rfq-id>                              cancel your RFQ
  help                                             show this help
  exit                                             quit";

/// A parsed command line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdminCommand {
    /// Send this message to the cluster.
    Send(Message),
    Help,
    Exit,
    /// A blank line.
    Empty,
}

/// A malformed command line: what is wrong and how the command is used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError {
    pub message: String,
    pub usage: &'static str,
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}\nusage: {}", self.message, self.usage)
    }
}

fn usage_of(command: &str) -> Option<&'static str> {
    Some(match command {
        "instrument-add" => "instrument-add <cusip> <min-size> [true|false]",
        "instrument-enable" => "instrument-enable <cusip>",
        "instrument-disable" => "instrument-disable <cusip>",
        "instrument-list" => "instrument-list",
        "rfq-create" => "rfq-create <cusip> <quantity> <buy|sell> [expire-seconds]",
        "rfq-quote" => "rfq-quote <rfq-id> <price>",
        "rfq-counter" => "rfq-counter <rfq-id> <price>",
        "rfq-accept" => "rfq-accept <rfq-id>",
        "rfq-reject" => "rfq-reject <rfq-id>",
        "rfq-cancel" => "rfq-cancel <rfq-id>",
        "help" => "help",
        "exit" => "exit",
        _ => return None,
    })
}

struct Args<'a> {
    words: std::slice::Iter<'a, &'a str>,
    usage: &'static str,
}

impl<'a> Args<'a> {
    fn err<T>(&self, message: String) -> Result<T, ParseError> {
        Err(ParseError {
            message,
            usage: self.usage,
        })
    }

    fn next(&mut self, what: &str) -> Result<&'a str, ParseError> {
        match self.words.next() {
            Some(w) => Ok(w),
            None => self.err(format!("missing <{what}>")),
        }
    }

    fn number<T: std::str::FromStr>(&mut self, what: &str) -> Result<T, ParseError> {
        let w = self.next(what)?;
        w.parse()
            .or_else(|_| self.err(format!("<{what}> must be a number, got '{w}'")))
    }

    fn cusip(&mut self) -> Result<Cusip, ParseError> {
        let w = self.next("cusip")?;
        Cusip::new(w).or_else(|e| self.err(format!("bad cusip '{w}': {e}")))
    }

    fn optional(&mut self) -> Option<&'a str> {
        self.words.next().copied()
    }

    fn end(&mut self) -> Result<(), ParseError> {
        match self.words.next() {
            None => Ok(()),
            Some(w) => self.err(format!("unexpected argument '{w}'")),
        }
    }
}

/// Parses one command line for `user_id` at wall-clock `now_ms`; `correlation` identifies the
/// request (Req 17.2-17.4, 17.6).
pub fn parse_line(
    line: &str,
    user_id: i32,
    now_ms: i64,
    correlation: Correlation,
) -> Result<AdminCommand, ParseError> {
    let words: Vec<&str> = line.split_whitespace().collect();
    let Some((&command, rest)) = words.split_first() else {
        return Ok(AdminCommand::Empty);
    };
    let Some(usage) = usage_of(command) else {
        return Err(ParseError {
            message: format!("unknown command '{command}'"),
            usage: USAGE,
        });
    };
    let mut a = Args {
        words: rest.iter(),
        usage,
    };
    let message: Message = match command {
        "help" => {
            a.end()?;
            return Ok(AdminCommand::Help);
        }
        "exit" => {
            a.end()?;
            return Ok(AdminCommand::Exit);
        }
        "instrument-add" => {
            let cusip = a.cusip()?;
            let min_size: i32 = a.number("min-size")?;
            let enabled = match a.optional() {
                None | Some("true") => BooleanType::True,
                Some("false") => BooleanType::False,
                Some(w) => return a.err(format!("enabled must be true or false, got '{w}'")),
            };
            a.end()?;
            AddInstrument {
                correlation,
                cusip,
                enabled,
                min_size,
            }
            .into()
        }
        "instrument-enable" | "instrument-disable" => {
            let cusip = a.cusip()?;
            a.end()?;
            SetInstrumentEnabledFlag {
                correlation,
                cusip,
                enabled: if command == "instrument-enable" {
                    BooleanType::True
                } else {
                    BooleanType::False
                },
            }
            .into()
        }
        "instrument-list" => {
            a.end()?;
            ListInstrumentsCommand { correlation }.into()
        }
        "rfq-create" => {
            let cusip = a.cusip()?;
            let quantity: i64 = a.number("quantity")?;
            let side = match a.next("buy|sell")?.to_ascii_lowercase().as_str() {
                "buy" => Side::Buy,
                "sell" => Side::Sell,
                other => return a.err(format!("side must be buy or sell, got '{other}'")),
            };
            let seconds = match a.optional() {
                None => DEFAULT_EXPIRE_SECONDS,
                Some(w) => match w.parse::<i64>() {
                    Ok(s) if (1..=86_400).contains(&s) => s,
                    _ => return a.err(format!("expire-seconds must be 1..=86400, got '{w}'")),
                },
            };
            a.end()?;
            CreateRfqCommand {
                correlation,
                expire_time_ms: now_ms.saturating_add(seconds * 1_000),
                quantity,
                requester_side: side,
                cusip,
                requester_user_id: user_id,
            }
            .into()
        }
        "rfq-quote" | "rfq-counter" => {
            let rfq_id: i32 = a.number("rfq-id")?;
            let price: i64 = a.number("price")?;
            a.end()?;
            if command == "rfq-quote" {
                QuoteRfqCommand {
                    correlation,
                    rfq_id,
                    responder_user_id: user_id,
                    price,
                }
                .into()
            } else {
                CounterRfqCommand {
                    correlation,
                    rfq_id,
                    counter_user_id: user_id,
                    price,
                }
                .into()
            }
        }
        "rfq-accept" | "rfq-reject" | "rfq-cancel" => {
            let rfq_id: i32 = a.number("rfq-id")?;
            a.end()?;
            match command {
                "rfq-accept" => AcceptRfqCommand {
                    correlation,
                    rfq_id,
                    accept_user_id: user_id,
                }
                .into(),
                "rfq-reject" => RejectRfqCommand {
                    correlation,
                    rfq_id,
                    responder_user_id: user_id,
                    price: 0,
                }
                .into(),
                _ => CancelRfqCommand {
                    correlation,
                    rfq_id,
                    cancel_user_id: user_id,
                }
                .into(),
            }
        }
        _ => unreachable!("every command with a usage is handled"),
    };
    Ok(AdminCommand::Send(message))
}

fn user(id: i32) -> String {
    if id == i32::MIN {
        "-".to_string()
    } else {
        id.to_string()
    }
}

fn outcome(what: &str, rfq_id: i32, result: &str) -> String {
    if result == "SUCCESS" {
        format!("{what} RFQ {rfq_id}: ok")
    } else {
        format!("{what} RFQ failed: {result}")
    }
}

/// One line describing an egress message (Req 17.5).
pub fn describe(m: &Message) -> String {
    match m {
        Message::AddInstrumentResult(r) => format!("add instrument: {}", r.result.name()),
        Message::SetInstrumentEnabledFlagResult(r) => {
            format!("set instrument enabled flag: {}", r.result.name())
        }
        Message::ListInstrumentsResult(r) => format!("list instruments: {}", r.result.name()),
        Message::InstrumentsList(l) if l.values.is_empty() => "instruments: none".to_string(),
        Message::InstrumentsList(l) => format!(
            "instruments: {}",
            l.values
                .iter()
                .map(|v| format!(
                    "{} ({}, min {})",
                    v.cusip,
                    if v.enabled == BooleanType::True {
                        "enabled"
                    } else {
                        "disabled"
                    },
                    v.min_size
                ))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Message::CreateRfqConfirmEvent(c) => outcome("create", c.rfq_id, c.result.name()),
        Message::QuoteRfqConfirmEvent(c) => outcome("quote", c.rfq_id, c.result.name()),
        Message::CounterRfqConfirmEvent(c) => outcome("counter", c.rfq_id, c.result.name()),
        Message::AcceptRfqConfirmEvent(c) => outcome("accept", c.rfq_id, c.result.name()),
        Message::RejectRfqConfirmEvent(c) => outcome("reject", c.rfq_id, c.result.name()),
        Message::CancelRfqConfirmEvent(c) => outcome("cancel", c.rfq_id, c.result.name()),
        Message::RfqCreatedEvent(e) => format!(
            "RFQ {} created: {} {} {} (expires at {} ms)",
            e.rfq_id,
            e.requester_side.name(),
            e.quantity,
            e.cusip,
            e.expire_time_ms
        ),
        Message::RfqQuotedEvent(e) => format!(
            "RFQ {} quoted at {} by user {} (requester {})",
            e.rfq_id,
            e.price,
            user(e.responder_user_id),
            user(e.requester_user_id)
        ),
        Message::RfqCounteredEvent(e) => format!("RFQ {} countered at {}", e.rfq_id, e.price),
        Message::RfqAcceptedEvent(e) => format!(
            "RFQ {} accepted at {} by user {} (requester {}, responder {})",
            e.rfq_id,
            e.price,
            user(e.accepted_by_user_id),
            user(e.requester_user_id),
            user(e.responder_user_id)
        ),
        Message::RfqRejectedEvent(e) => format!(
            "RFQ {} rejected by user {} (requester {}, responder {})",
            e.rfq_id,
            user(e.rejected_by_user_id),
            user(e.requester_user_id),
            user(e.responder_user_id)
        ),
        Message::RfqCanceledEvent(e) => format!(
            "RFQ {} canceled (requester {}, responder {})",
            e.rfq_id,
            user(e.requester_user_id),
            user(e.responder_user_id)
        ),
        Message::RfqExpiredEvent(e) => format!(
            "RFQ {} expired (requester {}, responder {})",
            e.rfq_id,
            user(e.requester_user_id),
            user(e.responder_user_id)
        ),
        other => format!("unexpected {} from the cluster", other.name()),
    }
}

/// Generates correlation ids unique within the process (Req 17.4), shaped like a UUID:
/// `ssssssss-pppp-4hhh-8hhh-cccccccccccc` (start seconds, pid, counter).
#[derive(Debug, Clone)]
pub struct CorrelationIds {
    start_secs: u32,
    pid: u16,
    next: u64,
}

impl CorrelationIds {
    /// Seeded from the current time and process id.
    pub fn new() -> Self {
        let secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        Self::with_seed(secs as u32, std::process::id() as u16)
    }

    pub fn with_seed(start_secs: u32, pid: u16) -> Self {
        Self {
            start_secs,
            pid,
            next: 0,
        }
    }

    /// The next id.
    pub fn next_id(&mut self) -> Correlation {
        let n = self.next;
        self.next += 1;
        let s = format!(
            "{:08x}-{:04x}-4{:03x}-8{:03x}-{:012x}",
            self.start_secs,
            self.pid,
            (n >> 60) & 0xfff,
            (n >> 48) & 0xfff,
            n & 0xffff_ffff_ffff
        );
        Correlation::new(&s).expect("36 ASCII characters")
    }
}

impl Default for CorrelationIds {
    fn default() -> Self {
        Self::new()
    }
}

/// Command-line options of `rfq_admin`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdminArgs {
    pub user_id: i32,
    pub ingress_endpoints: String,
}

/// Usage of the `rfq_admin` binary.
pub const ADMIN_USAGE: &str = "usage: rfq_admin [--user <id>] [--endpoints <id=host:port,...>]
  the user id defaults to the USER_ID environment variable; valid users are 500, 501 and 502";

/// Parses `rfq_admin` arguments (without the program name); `env_user` is `USER_ID` (Req 17.3).
pub fn parse_args(args: &[String], env_user: Option<&str>) -> Result<AdminArgs, String> {
    let mut user: Option<String> = None;
    let mut endpoints = crate::local_cluster::INGRESS_ENDPOINTS.to_string();
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--user" => user = Some(it.next().ok_or("--user needs a value")?.clone()),
            "--endpoints" => endpoints = it.next().ok_or("--endpoints needs a value")?.clone(),
            other => return Err(format!("unknown argument '{other}'")),
        }
    }
    let user = user
        .or_else(|| env_user.map(str::to_string))
        .ok_or("no user id: pass --user <id> or set USER_ID")?;
    let user_id = user
        .trim()
        .parse()
        .map_err(|_| format!("user id must be a number, got '{user}'"))?;
    Ok(AdminArgs {
        user_id,
        ingress_endpoints: endpoints,
    })
}
