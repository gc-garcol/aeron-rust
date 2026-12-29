//! Egress to clients: one publication and one queue per client, as upstream's
//! `ClusterSession.responsePublication`, so a client that is gone delays nobody else.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use aeron_client::{Aeron, Publication};

/// How long a message waits for its client to connect or to make room.
const SEND_TIMEOUT: Duration = Duration::from_secs(5);

/// One client's response publication and the messages waiting for it, in order.
struct Client {
    publication: Publication,
    pending: VecDeque<(Vec<u8>, Instant)>,
}

/// Egress publications by `(channel, stream id)`.
pub(super) struct Egress<'a> {
    aeron: &'a Aeron,
    send_timeout: Duration,
    clients: HashMap<(String, i32), Client>,
}

impl<'a> Egress<'a> {
    pub(super) fn new(aeron: &'a Aeron) -> Self {
        Self {
            aeron,
            send_timeout: SEND_TIMEOUT,
            clients: HashMap::new(),
        }
    }

    /// Queues `bytes` for the client at `channel`, behind its earlier messages. A client whose
    /// channel cannot be published on gets nothing.
    pub(super) fn send(&mut self, channel: &str, stream_id: i32, bytes: Vec<u8>) {
        let message = (bytes, Instant::now() + self.send_timeout);
        let key = (channel.to_string(), stream_id);
        if let Some(client) = self.clients.get_mut(&key) {
            client.pending.push_back(message);
        } else if let Ok(publication) = self.aeron.add_publication(channel, stream_id) {
            let pending = VecDeque::from([message]);
            self.clients.insert(
                key,
                Client {
                    publication,
                    pending,
                },
            );
        }
    }

    /// Offers what every client can take now, drops messages that waited too long and closes
    /// the publications of clients that are gone. Returns the number of messages sent.
    pub(super) fn flush(&mut self) -> usize {
        let now = Instant::now();
        let mut work = 0;
        self.clients.retain(|_, client| {
            let connected = client.publication.is_connected();
            while let Some((bytes, deadline)) = client.pending.front() {
                if connected && matches!(client.publication.offer(bytes), Ok(r) if r.is_success()) {
                    work += 1;
                } else if now < *deadline {
                    break;
                }
                client.pending.pop_front();
            }
            let gone = !connected && client.pending.is_empty();
            if gone {
                client.publication.close();
            }
            !gone
        });
        work
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aeron_client::Context;

    #[test]
    fn a_client_that_is_gone_does_not_delay_the_others() {
        let base =
            std::env::temp_dir().join(format!("aeron-cluster-egress-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let mut driver = super::super::launch_driver(&base, &[]).unwrap();
        let aeron = Aeron::connect(Context::new(&base)).unwrap();
        let subscription = aeron
            .add_subscription("aeron:udp?endpoint=localhost:0", 102)
            .unwrap();
        let resolved = loop {
            if let Some(endpoint) = subscription.resolved_endpoint() {
                break endpoint;
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        let live = format!("aeron:udp?endpoint={resolved}");
        // Nobody listens on the discard port.
        let gone = "aeron:udp?endpoint=localhost:9";

        let mut egress = Egress::new(&aeron);
        egress.send(gone, 102, b"lost".to_vec());
        let expected: Vec<Vec<u8>> = (0..5u8).map(|i| vec![i; 8]).collect();
        for message in &expected {
            egress.send(&live, 102, message.clone());
        }
        let mut got: Vec<Vec<u8>> = Vec::new();
        // Less than the time a message waits for its client.
        let deadline = Instant::now() + SEND_TIMEOUT / 2;
        while got.len() < expected.len() {
            assert!(Instant::now() < deadline, "delivered only {got:?}");
            egress.flush();
            subscription.poll(|b, _| got.push(b.to_vec()), 10);
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(got, expected);

        // The client that never connected is forgotten once its messages expired.
        assert_eq!(egress.clients.len(), 2);
        egress.send_timeout = Duration::ZERO;
        egress.clients.retain(|key, _| key.0 == live);
        egress.send(gone, 102, b"lost".to_vec());
        egress.flush();
        let clients: Vec<&String> = egress.clients.keys().map(|(channel, _)| channel).collect();
        assert_eq!(clients, [&live]);

        driver.close();
        let _ = std::fs::remove_dir_all(&base);
    }
}
