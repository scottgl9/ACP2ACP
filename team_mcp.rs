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
    generation: u8,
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

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct Wait {
    /// IDs returned from send_peer for this task (one or two).
    request_ids: Vec<String>,
    /// Seconds to wait for correlated replies, from 5 to 1800.
    timeout_seconds: u64,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct AskAssigner {
    /// Unique ID on this peer. Reuse the same ID when retrying.
    message_id: String,
    /// Use "clarification" for missing instructions or "feedback" to get comments on a draft.
    kind: String,
    /// A concise question, with only the relevant excerpt if asking for feedback.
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
        Self::for_turn(peer, source, inbox, 0)
    }

    pub fn for_turn(
        peer: std::sync::Arc<Peer>,
        source: crate::store::Delivery,
        inbox: crate::store::Inbox,
        generation: u8,
    ) -> Self {
        Self {
            peer,
            source,
            inbox,
            tool_router: Self::tool_router(),
            generation,
        }
    }
    fn active(&self) -> Result<(), McpError> {
        if self
            .inbox
            .active_generation(&self.source, self.generation)
            .unwrap_or(false)
        {
            Ok(())
        } else {
            Err(tool_error("team tools are not active for this turn"))
        }
    }
    #[tool(
        description = "List allowed agent IDs and optional descriptions of what they are good at."
    )]
    async fn list_peers(&self) -> Result<CallToolResult, McpError> {
        self.active()?;
        let agents = self
            .peer
            .peer_cards()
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
        if self.generation >= crate::coordination::MAX_WAITS
            || self.source.message.kind.is_question()
        {
            return Err(tool_error("the continuation may only summarize results"));
        }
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
    #[tool(
        description = "Pause this task after your turn ends. Resume once when the selected peer replies arrive or the timeout is reached. Select receipts from send_peer or ask_assigner."
    )]
    async fn wait_for_peers(
        &self,
        Parameters(wait): Parameters<Wait>,
    ) -> Result<CallToolResult, McpError> {
        self.active()?;
        if self.generation >= crate::coordination::MAX_WAITS
            || self.source.message.kind.is_question()
            || !(5..=crate::coordination::MAX_WAIT_SECONDS).contains(&wait.timeout_seconds)
        {
            return Err(tool_error(
                "wait budget exhausted or invalid delay; choose 5 to 1800 seconds",
            ));
        }
        let children = self
            .peer
            .child_handles(&self.source, &wait.request_ids)
            .await
            .map_err(|_| tool_error("select one or two accepted send receipts from this task"))?;
        self.inbox.plan_wait_for(&self.source,self.generation,&children,wait.timeout_seconds,crate::store::now())
            .map_err(|_|tool_error("wait registration refused; verify task expiration and whether you already registered a wait"))?;
        Ok(CallToolResult::success(vec![Content::text(
            "Wait saved. End this turn now; the runner will resume this task once. Do not claim results arrived yet.",
        )]))
    }
    #[tool(
        description = "Ask the agent who delegated this task for clarification or feedback. The return route is scoped to the assignment, so no standing reverse grant is needed. Use wait_for_peers on the returned question ID if the answer is needed before completing your task."
    )]
    async fn ask_assigner(
        &self,
        Parameters(q): Parameters<AskAssigner>,
    ) -> Result<CallToolResult, McpError> {
        self.active()?;
        if self.generation >= crate::coordination::MAX_WAITS
            || self.source.message.kind != Kind::Request
            || self.source.message.delegated_from.is_none()
        {
            return Err(tool_error(
                "only a delegated task with stage budget remaining can ask its assigner",
            ));
        }
        let kind = match q.kind.as_str() {
            "clarification" => Kind::Clarification,
            "feedback" => Kind::Feedback,
            _ => return Err(tool_error("choose clarification or feedback")),
        };
        let m = Message {
            message_id: q.message_id,
            conversation_id: self.source.message.conversation_id.clone(),
            reply_to: Some(self.source.message.message_id.clone()),
            delegated_from: None,
            recipient: self.source.sender.clone(),
            kind,
            text: q.text,
            expires_at: self.source.message.expires_at,
        };
        let receipt=self.peer.send(&m).await.map_err(|_|tool_error("the assigner question was not admitted or confirmed; retry only with the same ID and text"))?;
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
