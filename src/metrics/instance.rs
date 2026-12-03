//! Identity of this process, for telling replicas apart.
//!
//! Every task of a horizontally scaled app serves its own `/_metrics`, and a
//! scraper that goes through a load balancer reaches a random one. The
//! `loco_instance_info{instance="<id>"}` gauge lets the scraper bucket samples
//! per task.
//!
//! The id is, in order of preference: the `LOCO_INSTANCE_ID` environment
//! variable, `HOSTNAME` (the container id on ECS, the pod name on Kubernetes),
//! or a random UUID generated at boot.

use std::sync::OnceLock;

static ID: OnceLock<String> = OnceLock::new();

fn from_env(get: impl Fn(&str) -> Option<String>) -> Option<String> {
    ["LOCO_INSTANCE_ID", "HOSTNAME"]
        .iter()
        .filter_map(|k| get(k))
        .map(|v| v.trim().to_owned())
        .find(|v| !v.is_empty())
}

/// This process's instance id. Stable for the life of the process.
#[must_use]
pub fn id() -> &'static str {
    ID.get_or_init(|| {
        from_env(|k| std::env::var(k).ok()).unwrap_or_else(|| uuid::Uuid::new_v4().to_string())
    })
}

/// Render `loco_instance_info`.
#[must_use]
pub(crate) fn render() -> String {
    format!(
        "# HELP loco_instance_info Identity of this process (always 1); the `instance` label tells replicas apart.\n\
         # TYPE loco_instance_info gauge\n\
         loco_instance_info{{instance=\"{}\"}} 1\n",
        super::escape_label(id())
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_precedence() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |k: &str| {
                pairs
                    .iter()
                    .find(|(name, _)| *name == k)
                    .map(|(_, v)| (*v).to_owned())
            }
        };
        assert_eq!(
            from_env(env(&[("LOCO_INSTANCE_ID", "a"), ("HOSTNAME", "b")])).as_deref(),
            Some("a")
        );
        assert_eq!(from_env(env(&[("HOSTNAME", "b")])).as_deref(), Some("b"));
        assert_eq!(from_env(env(&[("HOSTNAME", "  ")])), None);
        assert_eq!(from_env(env(&[])), None);
    }

    #[test]
    fn id_is_stable_and_rendered() {
        assert_eq!(id(), id());
        assert!(render().contains(&format!("loco_instance_info{{instance=\"{}\"}} 1", id())));
    }
}
