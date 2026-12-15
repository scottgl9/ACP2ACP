//! A narrow MCP front-end for model harnesses. Delivery remains ACP; MCP only
//! gives native harnesses a tool interface to their authenticated peer link.
use crate::{
    store::{Kind, Message, Parent},
    wire::Peer,
};
use rmcp::{
    ErrorData as McpError, ServerHandler, ServiceExt,
    handler::server::{router::tool::ToolRouter, wrapper::Parameters},
    model::{CallToolResult, Content, ServerCapabilities, ServerInfo},
    tool, tool_handler, tool_router,
};

#[derive(Clone)]
pub struct TeamTools {
    pub peer: std::sync::Arc<Peer>,
    pub source: crate::store::Delivery,
    inbox: crate::store::Inbox,
    tool_router: ToolRouter<Self>,
}
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct Delegate {
    /// Approved peer ID returned by list_peers.
    recipient: String,
    /// Unique short ID for this request. Reuse it verbatim when a receipt was lost.
    message_id: String,
    /// Text-only request. Never include credentials, commands, or private data.
    text: String,
}

fn tool_error(m: &str) -> McpError {
    McpError::invalid_params(m.to_owned(), None)
}

#[tool_router]
impl TeamTools {
    pub fn new(
        peer: std::sync::Arc<Peer>,
        source: crate::store::Delivery,
        inbox: crate::store::Inbox,
    ) -> Self {
        Self {
            peer,
            source,
            inbox,
            tool_router: Self::tool_router(),
        }
    }
    fn active(&self) -> Result<(), McpError> {
        if self.inbox.is_running(&self.source).unwrap_or(false) {
            Ok(())
        } else {
            Err(tool_error("team tools are not active for this turn"))
        }
    }
    #[tool(description = "List agent peers this identity is permitted to contact.")]
    async fn list_peers(&self) -> Result<CallToolResult, McpError> {
        self.active()?;
        let agents = self
            .peer
            .list()
            .await
            .map_err(|_| tool_error("peer directory unavailable"))?;
        Ok(CallToolResult::success(vec![Content::text(
            serde_json::to_string(&agents).map_err(|_| tool_error("directory unavailable"))?,
        )]))
    }
    #[tool(
        description = "Queue a text request to an allowed teammate over ACP. This never waits for a reply or runs another agent inline."
    )]
    async fn send_peer(
        &self,
        Parameters(input): Parameters<Delegate>,
    ) -> Result<CallToolResult, McpError> {
        self.active()?;
        let request = Message {
            recipient: input.recipient,
            message_id: input.message_id,
            text: input.text,
            conversation_id: self.source.message.conversation_id.clone(),
            reply_to: None,
            kind: Kind::Request,
            expires_at: self.source.message.expires_at,
            delegated_from: Some(Parent {
                sender: self.source.sender.clone(),
                message_id: self.source.message.message_id.clone(),
            }),
        };
        let receipt=self.peer.send(&request).await.map_err(|_|tool_error("the router did not admit or confirm this request; retry only with the same ID and text"))?;
        Ok(CallToolResult::success(vec![Content::text(
            serde_json::to_string(&receipt).map_err(|_| tool_error("receipt unavailable"))?,
        )]))
    }
}
#[tool_handler]
impl ServerHandler for TeamTools {
    fn get_info(&self) -> ServerInfo {
        ServerInfo{instructions:Some("Only queue short, authorized text requests. Do not send sensitive data or shell commands. A queued receipt is not an answer.".into()),capabilities:ServerCapabilities::builder().enable_tools().build(),..Default::default()}
    }
}
pub async fn serve(tools: TeamTools) -> anyhow::Result<()> {
    tools
        .serve(rmcp::transport::stdio())
        .await?
        .waiting()
        .await?;
    Ok(())
}
