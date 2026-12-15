use crate::acp::session_hub::SessionHub;
use agent_client_protocol::schema::v1::{
    SessionId, SessionNotification, SessionUpdate, ToolCall, ToolCallUpdate,
};
use agent_client_protocol::{Client, ConnectionTo};
use std::sync::Arc;

#[derive(Clone)]
pub(crate) struct ToolCallNotifier {
    connection: ConnectionTo<Client>,
    session_id: SessionId,
    fanout: Option<(Arc<SessionHub>, u64)>,
}

impl ToolCallNotifier {
    pub(crate) fn new(connection: &ConnectionTo<Client>, session_id: &SessionId) -> Self {
        Self {
            connection: connection.clone(),
            session_id: session_id.clone(),
            fanout: None,
        }
    }

    /// Notify the originating connection and every other connection observing
    /// the session.
    pub(crate) fn broadcast(
        connection: &ConnectionTo<Client>,
        session_id: &SessionId,
        hub: Arc<SessionHub>,
        origin: u64,
    ) -> Self {
        Self {
            connection: connection.clone(),
            session_id: session_id.clone(),
            fanout: Some((hub, origin)),
        }
    }

    fn notify(&self, update: SessionUpdate) -> Result<(), agent_client_protocol::Error> {
        let notification = SessionNotification::new(self.session_id.clone(), update);
        if let Some((hub, origin)) = &self.fanout {
            hub.broadcast_standard(self.session_id.0.as_ref(), *origin, &notification);
        }
        self.connection.send_notification(notification)
    }

    pub(crate) fn send_initial(
        &self,
        tool_call: ToolCall,
    ) -> Result<(), agent_client_protocol::Error> {
        self.notify(SessionUpdate::ToolCall(tool_call))
    }

    pub(crate) fn send_update(
        &self,
        update: ToolCallUpdate,
    ) -> Result<(), agent_client_protocol::Error> {
        self.notify(SessionUpdate::ToolCallUpdate(update))
    }
}
