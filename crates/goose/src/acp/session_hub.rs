use crate::acp::custom_notifications::GooseSessionNotification;
use agent_client_protocol::schema::v1::SessionNotification;
use agent_client_protocol::{Client, ConnectionTo};
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use tracing::debug;

/// Delivers session notifications to one ACP connection.
///
/// Implemented for a live [`ConnectionTo<Client>`]; tests use a recording sink.
pub(crate) trait NotificationSink: Send + Sync {
    fn send_standard(
        &self,
        notification: &SessionNotification,
    ) -> Result<(), agent_client_protocol::Error>;
    fn send_goose(
        &self,
        notification: &GooseSessionNotification,
    ) -> Result<(), agent_client_protocol::Error>;
}

impl NotificationSink for ConnectionTo<Client> {
    fn send_standard(
        &self,
        notification: &SessionNotification,
    ) -> Result<(), agent_client_protocol::Error> {
        self.send_notification(notification.clone())
    }

    fn send_goose(
        &self,
        notification: &GooseSessionNotification,
    ) -> Result<(), agent_client_protocol::Error> {
        self.send_notification(notification.clone())
    }
}

#[derive(Clone)]
enum Outbound {
    Standard(SessionNotification),
    Goose(GooseSessionNotification),
}

struct Subscriber {
    connection_id: u64,
    sink: Arc<dyn NotificationSink>,
    supports_goose_custom_notifications: bool,
    live: bool,
    pending: Vec<Outbound>,
}

/// Fans session updates out to every connection observing a session.
///
/// `goose serve` (and the local leader) create one hub per server process, so
/// connections on that server that created or loaded a session see each
/// other's turns.  A subscriber subscribed with `live = false` buffers updates
/// until it is activated, which lets `session/load` replay history and then
/// receive live updates without a gap or duplicates.
#[derive(Default)]
pub struct SessionHub {
    subscribers: Mutex<HashMap<String, Vec<Subscriber>>>,
}

impl fmt::Debug for SessionHub {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let sessions = self.subscribers.lock().map(|s| s.len()).unwrap_or(0);
        f.debug_struct("SessionHub")
            .field("sessions", &sessions)
            .finish()
    }
}

impl SessionHub {
    /// Creates a hub to share across every connection of one server.
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Subscribe `connection_id` to updates for `session_id`.
    ///
    /// When `live` is false, updates for this subscriber are queued until
    /// `subscribe` is called again with `live = true` for the same session and
    /// connection.  Subscribing the same connection again updates its sink and
    /// support flag.
    pub(crate) fn subscribe(
        &self,
        session_id: &str,
        connection_id: u64,
        sink: Arc<dyn NotificationSink>,
        supports_goose_custom_notifications: bool,
        live: bool,
    ) {
        let mut delayed = Vec::new();
        {
            let mut subscribers = self.subscribers.lock().expect("session hub poisoned");
            let list = subscribers.entry(session_id.to_string()).or_default();
            if let Some(existing) = list.iter_mut().find(|s| s.connection_id == connection_id) {
                existing.sink = sink;
                existing.supports_goose_custom_notifications = supports_goose_custom_notifications;
                if live && !existing.live {
                    existing.live = true;
                    let pending = std::mem::take(&mut existing.pending);
                    let sink = Arc::clone(&existing.sink);
                    let supports = existing.supports_goose_custom_notifications;
                    for outbound in pending {
                        delayed.push((sink.clone(), connection_id, supports, outbound));
                    }
                }
            } else {
                list.push(Subscriber {
                    connection_id,
                    sink,
                    supports_goose_custom_notifications,
                    live,
                    pending: Vec::new(),
                });
            }
        }
        for (sink, connection_id, supports, outbound) in delayed {
            deliver(&sink, connection_id, supports, &outbound);
        }
    }

    /// Remove every subscription held by `connection_id`.
    pub(crate) fn remove_connection(&self, connection_id: u64) {
        let mut subscribers = self.subscribers.lock().expect("session hub poisoned");
        subscribers.retain(|_, list| {
            list.retain(|subscriber| subscriber.connection_id != connection_id);
            !list.is_empty()
        });
    }

    /// Drop all subscribers for `session_id`, e.g. after the session is closed.
    pub(crate) fn remove_session(&self, session_id: &str) {
        self.subscribers
            .lock()
            .expect("session hub poisoned")
            .remove(session_id);
    }

    /// Fan a standard ACP session notification out to every subscriber except
    /// the origin connection, which sends the notification itself.
    pub(crate) fn broadcast_standard(
        &self,
        session_id: &str,
        origin: u64,
        notification: &SessionNotification,
    ) {
        self.broadcast(session_id, origin, Outbound::Standard(notification.clone()));
    }

    /// Fan a goose-specific notification out to every subscriber that supports
    /// goose custom notifications, except the origin connection.
    pub(crate) fn broadcast_goose(
        &self,
        session_id: &str,
        origin: u64,
        notification: &GooseSessionNotification,
    ) {
        self.broadcast(session_id, origin, Outbound::Goose(notification.clone()));
    }

    fn broadcast(&self, session_id: &str, origin: u64, outbound: Outbound) {
        let mut deliveries = Vec::new();
        {
            let mut subscribers = self.subscribers.lock().expect("session hub poisoned");
            let Some(list) = subscribers.get_mut(session_id) else {
                return;
            };
            for subscriber in list.iter_mut() {
                if subscriber.connection_id == origin {
                    continue;
                }
                if subscriber.live {
                    deliveries.push((
                        Arc::clone(&subscriber.sink),
                        subscriber.connection_id,
                        subscriber.supports_goose_custom_notifications,
                        outbound.clone(),
                    ));
                } else {
                    subscriber.pending.push(outbound.clone());
                }
            }
        }
        for (sink, connection_id, supports, outbound) in deliveries {
            deliver(&sink, connection_id, supports, &outbound);
        }
    }

    #[cfg(test)]
    fn subscriber_count(&self, session_id: &str) -> usize {
        self.subscribers
            .lock()
            .expect("session hub poisoned")
            .get(session_id)
            .map_or(0, Vec::len)
    }
}

fn deliver(
    sink: &Arc<dyn NotificationSink>,
    connection_id: u64,
    supports_goose_custom_notifications: bool,
    outbound: &Outbound,
) {
    let result = match outbound {
        Outbound::Standard(notification) => sink.send_standard(notification),
        Outbound::Goose(notification) if supports_goose_custom_notifications => {
            sink.send_goose(notification)
        }
        Outbound::Goose(_) => return,
    };
    if let Err(error) = result {
        debug!(
            connection_id,
            ?error,
            "failed to send a session update to a subscriber"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::acp::custom_notifications::{
        GooseSessionUpdate, StatusMessage, StatusMessageUpdate,
    };
    use agent_client_protocol::schema::v1::{SessionId, SessionInfoUpdate, SessionUpdate};

    #[derive(Default)]
    struct RecordingSink {
        standard: Mutex<Vec<String>>,
        goose: Mutex<Vec<String>>,
    }

    impl NotificationSink for RecordingSink {
        fn send_standard(
            &self,
            _notification: &SessionNotification,
        ) -> Result<(), agent_client_protocol::Error> {
            self.standard.lock().unwrap().push("standard".to_string());
            Ok(())
        }

        fn send_goose(
            &self,
            notification: &GooseSessionNotification,
        ) -> Result<(), agent_client_protocol::Error> {
            self.goose
                .lock()
                .unwrap()
                .push(notification.session_id.clone());
            Ok(())
        }
    }

    fn session_id() -> SessionId {
        SessionId::new("s1")
    }

    fn standard() -> SessionNotification {
        SessionNotification::new(
            session_id(),
            SessionUpdate::SessionInfoUpdate(SessionInfoUpdate::new()),
        )
    }

    fn goose() -> GooseSessionNotification {
        GooseSessionNotification {
            session_id: "s1".to_string(),
            update: GooseSessionUpdate::StatusMessage(StatusMessageUpdate {
                status: StatusMessage::Notice {
                    message: "hello".to_string(),
                },
            }),
        }
    }

    #[test]
    fn broadcasts_to_other_connections_only() {
        let hub = SessionHub::new();
        let a = Arc::new(RecordingSink::default());
        let b = Arc::new(RecordingSink::default());
        hub.subscribe("s1", 1, a.clone(), true, true);
        hub.subscribe("s1", 2, b.clone(), true, true);

        hub.broadcast_standard("s1", 1, &standard());

        assert!(a.standard.lock().unwrap().is_empty());
        assert_eq!(b.standard.lock().unwrap().len(), 1);
    }

    #[test]
    fn goose_notifications_only_reach_supporting_subscribers() {
        let hub = SessionHub::new();
        let supported = Arc::new(RecordingSink::default());
        let unsupported = Arc::new(RecordingSink::default());
        hub.subscribe("s1", 1, supported.clone(), true, true);
        hub.subscribe("s1", 2, unsupported.clone(), false, true);

        hub.broadcast_goose("s1", 99, &goose());

        assert_eq!(supported.goose.lock().unwrap().len(), 1);
        assert!(unsupported.goose.lock().unwrap().is_empty());
        assert!(unsupported.standard.lock().unwrap().is_empty());
    }

    #[test]
    fn paused_subscriber_buffers_until_activated() {
        let hub = SessionHub::new();
        let paused = Arc::new(RecordingSink::default());
        let other = Arc::new(RecordingSink::default());
        hub.subscribe("s1", 1, paused.clone(), true, false);
        hub.subscribe("s1", 2, other.clone(), true, true);

        hub.broadcast_standard("s1", 99, &standard());
        assert!(paused.standard.lock().unwrap().is_empty());
        assert_eq!(other.standard.lock().unwrap().len(), 1);

        hub.subscribe("s1", 1, paused.clone(), true, true);
        assert_eq!(paused.standard.lock().unwrap().len(), 1);
    }

    #[test]
    fn removing_a_connection_drops_all_its_subscriptions() {
        let hub = SessionHub::new();
        let sink = Arc::new(RecordingSink::default());
        hub.subscribe("s1", 1, sink.clone(), true, true);
        hub.subscribe("s2", 1, sink.clone(), true, true);
        hub.subscribe("s1", 2, sink.clone(), true, true);

        hub.remove_connection(1);

        assert_eq!(hub.subscriber_count("s1"), 1);
        assert_eq!(hub.subscriber_count("s2"), 0);
    }
}
