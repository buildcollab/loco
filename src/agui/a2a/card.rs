//! Building an agent's A2A card from its declaration.

use std::collections::HashMap;

use a2a::{
    AgentCapabilities, AgentCard, AgentInterface, AgentProvider, AgentSkill,
    HttpAuthSecurityScheme, SecurityScheme, TRANSPORT_PROTOCOL_HTTP_JSON,
    TRANSPORT_PROTOCOL_JSONRPC,
};

use super::A2aOptions;
use crate::agui::agent::Agent;

/// Name of the bearer-token security scheme on the card.
pub const BEARER_SCHEME: &str = "bearer";

/// The media types an agent's A2A interface takes in and gives out.
pub(crate) const INPUT_MODES: [&str; 3] = ["text/plain", "application/json", "image/*"];
pub(crate) const OUTPUT_MODES: [&str; 2] = ["text/plain", "text/markdown"];

/// The card for `agent`, served at `base_url` (the agent's A2A root, e.g.
/// `https://example.com/a2a/support`).
#[must_use]
pub fn agent_card(agent: &dyn Agent, base_url: &str, opts: &A2aOptions) -> AgentCard {
    let description = match agent.description() {
        "" => agent.name().to_string(),
        d => d.to_string(),
    };
    let skills = agent
        .skills()
        .into_iter()
        .map(|s| AgentSkill {
            id: s.id,
            name: s.name,
            description: s.description,
            // The card requires at least one tag per skill.
            tags: if s.tags.is_empty() {
                vec![agent.name().to_string()]
            } else {
                s.tags
            },
            examples: (!s.examples.is_empty()).then_some(s.examples),
            input_modes: None,
            output_modes: None,
            security_requirements: None,
        })
        .collect();
    let (security_schemes, security_requirements) = if opts.require_auth {
        let scheme = SecurityScheme::HttpAuth(HttpAuthSecurityScheme {
            scheme: "Bearer".to_string(),
            description: Some("A JWT issued by this application.".to_string()),
            bearer_format: Some("JWT".to_string()),
        });
        (
            Some(HashMap::from([(BEARER_SCHEME.to_string(), scheme)])),
            Some(vec![HashMap::from([(
                BEARER_SCHEME.to_string(),
                Vec::new(),
            )])]),
        )
    } else {
        (None, None)
    };
    AgentCard {
        name: agent.name().to_string(),
        description,
        version: opts.version.clone(),
        supported_interfaces: vec![
            AgentInterface::new(format!("{base_url}/jsonrpc"), TRANSPORT_PROTOCOL_JSONRPC),
            AgentInterface::new(base_url, TRANSPORT_PROTOCOL_HTTP_JSON),
        ],
        capabilities: AgentCapabilities {
            streaming: Some(true),
            push_notifications: Some(opts.push_notifications),
            extensions: None,
            extended_agent_card: Some(false),
        },
        default_input_modes: INPUT_MODES.map(String::from).to_vec(),
        default_output_modes: OUTPUT_MODES.map(String::from).to_vec(),
        skills,
        provider: opts
            .provider
            .as_ref()
            .map(|(organization, url)| AgentProvider {
                organization: organization.clone(),
                url: url.clone(),
            }),
        documentation_url: None,
        icon_url: None,
        security_schemes,
        security_requirements,
        signatures: None,
    }
}
