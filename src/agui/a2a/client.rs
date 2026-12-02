//! Calling other agents over A2A.
//!
//! [`A2aSubagent`] makes a remote A2A agent — another service, another
//! framework, or another deployment of this one — available to a run as a
//! [`Subagent`]: the parent's model delegates to it by name, exactly as it
//! would to a [`LocalSubagent`](crate::agui::subagent::LocalSubagent).
//!
//! ```rust,ignore
//! let mut subagents = SubagentRegistry::default();
//! subagents.register(
//!     A2aSubagent::connect("https://agents.example.com/a2a/researcher")
//!         .await?
//!         .with_bearer(token),
//! );
//! ```

use std::sync::Arc;

use a2a::{
    AgentCard, Message, Part, Role, SendMessageConfiguration, SendMessageRequest,
    SendMessageResponse, Task, TaskState as A2aState,
};
use a2a_client::agent_card::AgentCardResolver;
use a2a_client::auth::AuthInterceptor;
use a2a_client::A2AClientFactory;
use async_trait::async_trait;

use crate::agui::provider::Usage;
use crate::agui::subagent::{Subagent, SubagentCtx, SubagentOutput};
use crate::agui::transport::EventSink;
use crate::{Error, Result};

/// A remote agent, reached over A2A, that a run can delegate to.
pub struct A2aSubagent {
    card: AgentCard,
    name: String,
    bearer: Option<String>,
}

fn remote(err: impl std::fmt::Display) -> Error {
    Error::Message(format!("remote agent: {err}"))
}

/// A tool name the model can call: the card's name, reduced to
/// `[a-z0-9_]`.
fn tool_name(name: &str) -> String {
    let slug: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    slug.trim_matches('_').to_string()
}

/// The text a finished task delivers: its artifacts' text parts, or failing
/// that its final status message.
fn task_text(task: &Task) -> String {
    let from_artifacts = task
        .artifacts
        .iter()
        .flatten()
        .flat_map(|a| a.parts.iter())
        .filter_map(Part::as_text)
        .collect::<Vec<_>>()
        .join("\n\n");
    if !from_artifacts.is_empty() {
        return from_artifacts;
    }
    task.status
        .message
        .as_ref()
        .map(message_text)
        .unwrap_or_default()
}

fn message_text(message: &Message) -> String {
    message
        .parts
        .iter()
        .filter_map(Part::as_text)
        .collect::<Vec<_>>()
        .join("\n\n")
}

impl A2aSubagent {
    /// Fetch the agent card under `base_url` (its
    /// `/.well-known/agent-card.json`) and build a subagent from it.
    ///
    /// # Errors
    /// If the card cannot be fetched or parsed.
    pub async fn connect(base_url: &str) -> Result<Self> {
        let card = AgentCardResolver::new(None)
            .resolve(base_url)
            .await
            .map_err(remote)?;
        Ok(Self::from_card(card))
    }

    /// Build a subagent from a card already in hand.
    #[must_use]
    pub fn from_card(card: AgentCard) -> Self {
        Self {
            name: tool_name(&card.name),
            card,
            bearer: None,
        }
    }

    /// Authenticate to the remote agent with a bearer token.
    #[must_use]
    pub fn with_bearer(mut self, token: impl Into<String>) -> Self {
        self.bearer = Some(token.into());
        self
    }

    /// Override the tool name the parent's model delegates by.
    #[must_use]
    pub fn named(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// The remote agent's card.
    #[must_use]
    pub const fn card(&self) -> &AgentCard {
        &self.card
    }
}

#[async_trait]
impl Subagent for A2aSubagent {
    fn name(&self) -> String {
        self.name.clone()
    }

    fn description(&self) -> String {
        let skills = self
            .card
            .skills
            .iter()
            .map(|s| format!("{}: {}", s.name, s.description))
            .collect::<Vec<_>>()
            .join("; ");
        if skills.is_empty() {
            self.card.description.clone()
        } else {
            format!("{} (skills — {skills})", self.card.description)
        }
    }

    /// Send `input` to the remote agent and wait for its task to settle.
    ///
    /// # Errors
    /// If the remote agent cannot be reached, its task fails, is rejected or
    /// canceled, or it stops to ask for input — a delegated task has nobody to
    /// answer on its behalf.
    async fn run(
        &self,
        input: &str,
        _ctx: &SubagentCtx,
        _sink: &dyn EventSink,
    ) -> Result<SubagentOutput> {
        let mut factory = A2AClientFactory::builder();
        if let Some(token) = &self.bearer {
            factory = factory.with_interceptor(Arc::new(AuthInterceptor::bearer(token.clone())));
        }
        let client = factory
            .build()
            .create_from_card(&self.card)
            .await
            .map_err(remote)?;
        let request = SendMessageRequest {
            message: Message::new(Role::User, vec![Part::text(input)]),
            // Blocking: return once the task is terminal or interrupted.
            configuration: Some(SendMessageConfiguration {
                accepted_output_modes: Some(vec!["text/plain".to_string()]),
                task_push_notification_config: None,
                history_length: Some(0),
                return_immediately: Some(false),
            }),
            metadata: None,
            tenant: None,
        };
        let text = match client.send_message(&request).await.map_err(remote)? {
            SendMessageResponse::Message(message) => message_text(&message),
            SendMessageResponse::Task(task) => match task.status.state {
                A2aState::Completed => task_text(&task),
                state => {
                    let why = task
                        .status
                        .message
                        .as_ref()
                        .map(message_text)
                        .unwrap_or_default();
                    return Err(remote(format!("task ended {state:?}: {why}")));
                }
            },
        };
        Ok(SubagentOutput {
            text,
            usage: Usage::default(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_names_are_model_safe() {
        assert_eq!(tool_name("Research Agent (v2)"), "research_agent__v2");
        assert_eq!(tool_name("support"), "support");
    }
}
