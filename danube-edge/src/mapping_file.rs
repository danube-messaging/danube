//! The edge's MQTT mappings from a file: `danube up edge --edge-config FILE`.
//!
//! Read once at startup; a change is an edit and a restart (ADR 0006 allows
//! this one startup file: mappings are structured data that flags cannot
//! express). The file holds mappings only:
//!
//! ```yaml
//! topic_mappings:
//!   - mqtt_pattern: "sensors/+/telemetry"
//!     danube_topic: "/plant-7/telemetry"
//!     schema_subject: "telemetry-events"
//!     validation_policy: enforce
//!     extract_attributes: { device_id: "$1" }
//! ```
//!
//! It is checked strictly, and every problem is reported at once: a bad
//! file stops the edge, so it never runs with half of its mappings.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use danube_core::topic_path::TopicPath;
use serde::Deserialize;

use crate::config::{validate_mqtt_filter, TopicMapping};

/// The file. Unknown keys are errors, so a typo is never silently ignored.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MappingDocument {
    topic_mappings: Vec<StrictMapping>,
}

/// [`TopicMapping`], without unknown keys. (A `--recovery-config` stays
/// lenient for compatibility.)
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StrictMapping {
    mqtt_pattern: String,
    danube_topic: String,
    #[serde(default)]
    schema_subject: Option<String>,
    #[serde(default)]
    validation_policy: Option<String>,
    #[serde(default)]
    extract_attributes: HashMap<String, String>,
}

impl From<StrictMapping> for TopicMapping {
    fn from(m: StrictMapping) -> Self {
        TopicMapping {
            mqtt_pattern: m.mqtt_pattern,
            danube_topic: m.danube_topic,
            schema_subject: m.schema_subject,
            validation_policy: m.validation_policy,
            extract_attributes: m.extract_attributes,
        }
    }
}

/// Reads and checks the mapping file of edge `edge_name`.
pub fn load(path: &Path, edge_name: &str) -> anyhow::Result<Vec<TopicMapping>> {
    let yaml = std::fs::read_to_string(path)
        .map_err(|e| anyhow::anyhow!("cannot read --edge-config '{}': {e}", path.display()))?;
    parse(&yaml, edge_name)
        .map_err(|why| anyhow::anyhow!("invalid --edge-config '{}':\n{why}", path.display()))
}

/// Parses and checks a mapping document. `Err` lists every problem, one per
/// line.
pub fn parse(yaml: &str, edge_name: &str) -> Result<Vec<TopicMapping>, String> {
    let doc: MappingDocument = serde_yaml::from_str(yaml).map_err(|e| format!("  - {e}"))?;
    let mappings: Vec<TopicMapping> = doc.topic_mappings.into_iter().map(Into::into).collect();
    let problems = check(&mappings, edge_name);
    if problems.is_empty() {
        Ok(mappings)
    } else {
        Err(problems
            .iter()
            .map(|p| format!("  - {p}"))
            .collect::<Vec<_>>()
            .join("\n"))
    }
}

fn check(mappings: &[TopicMapping], edge_name: &str) -> Vec<String> {
    if mappings.is_empty() {
        return vec![
            "topic_mappings is empty (leave out --edge-config to use the default '#' -> \
             /{edge}/ingest)"
                .to_string(),
        ];
    }
    let mut problems = Vec::new();
    let mut patterns = HashSet::new();
    // Schema and policy apply per Danube topic: the first mapping to a topic
    // sets them, so every other mapping to it must agree.
    let mut topic_settings: HashMap<&str, (usize, TopicSettings)> = HashMap::new();
    for (i, m) in mappings.iter().enumerate() {
        let at = format!("mapping {} ('{}')", i + 1, m.mqtt_pattern);
        if let Err(why) = validate_mqtt_filter(&m.mqtt_pattern) {
            problems.push(format!("{at}: mqtt_pattern: {why}"));
        }
        if !patterns.insert(m.mqtt_pattern.as_str()) {
            problems.push(format!(
                "{at}: the same mqtt_pattern is mapped twice (the first one would win)"
            ));
        }
        if let Some(why) = topic_problem(&m.danube_topic, edge_name) {
            problems.push(format!("{at}: danube_topic '{}': {why}", m.danube_topic));
        }
        problems.extend(subject_problem(m).map(|why| format!("{at}: {why}")));
        problems.extend(policy_problem(m).map(|why| format!("{at}: {why}")));
        let settings = TopicSettings::of(m);
        match topic_settings.get(m.danube_topic.as_str()) {
            Some((first, earlier)) if *earlier != settings => problems.push(format!(
                "{at}: danube_topic '{}' has schema {} and validation {} here, but {} and {} \
                 in mapping {} (schema and validation are per topic: make them the same)",
                m.danube_topic,
                settings.subject_label(),
                settings.policy,
                earlier.subject_label(),
                earlier.policy,
                first + 1
            )),
            Some(_) => {}
            None => {
                topic_settings.insert(&m.danube_topic, (i, settings));
            }
        }
        problems.extend(
            attribute_problems(m)
                .into_iter()
                .map(|why| format!("{at}: {why}")),
        );
    }
    problems
}

/// A Danube topic of this edge: `/{edge}/{name}`, fixed (not built from the
/// device topic: one cloud topic per device would explode, ADR 0012).
fn topic_problem(topic: &str, edge_name: &str) -> Option<String> {
    if !topic.starts_with(&format!("/{edge_name}/")) {
        return Some(format!("must be under /{edge_name}/"));
    }
    if topic.contains(['{', '$', '+', '#']) {
        return Some("must be a fixed topic, not built from the MQTT topic".to_string());
    }
    if !TopicPath::is_valid_canonical(topic) {
        return Some("not a valid topic name".to_string());
    }
    None
}

/// What a Danube topic gets from its mappings: schema subject and policy
/// (`none` or `enforce`, any case, as the runtime reads it).
#[derive(Debug, PartialEq, Eq)]
struct TopicSettings {
    subject: Option<String>,
    policy: String,
}

impl TopicSettings {
    fn of(m: &TopicMapping) -> Self {
        Self {
            subject: m.schema_subject.clone(),
            policy: m
                .validation_policy
                .as_deref()
                .unwrap_or("none")
                .to_ascii_lowercase(),
        }
    }

    fn subject_label(&self) -> String {
        match &self.subject {
            Some(s) => format!("'{s}'"),
            None => "none".to_string(),
        }
    }
}

fn subject_problem(m: &TopicMapping) -> Option<String> {
    m.schema_subject
        .as_deref()
        .is_some_and(|s| s.trim().is_empty())
        .then(|| "schema_subject is empty (leave it out for raw bytes)".to_string())
}

fn policy_problem(m: &TopicMapping) -> Option<String> {
    let policy = m.validation_policy.as_deref().map(str::to_ascii_lowercase);
    match policy.as_deref() {
        None | Some("none") => None,
        Some("enforce") if m.schema_subject.is_none() => {
            Some("validation_policy enforce needs a schema_subject".to_string())
        }
        Some("enforce") => None,
        Some(_) => Some(format!(
            "validation_policy '{}' is not one of: none, enforce",
            m.validation_policy.as_deref().unwrap_or_default()
        )),
    }
}

/// `extract_attributes` values are `$1`..`$n`, the `+` levels of the
/// pattern in order (`#` captures nothing).
fn attribute_problems(m: &TopicMapping) -> Vec<String> {
    let captures = m.mqtt_pattern.split('/').filter(|l| *l == "+").count();
    let mut problems: Vec<String> = m
        .extract_attributes
        .iter()
        .filter(|(_, template)| {
            !template
                .strip_prefix('$')
                .and_then(|n| n.parse::<usize>().ok())
                .is_some_and(|n| (1..=captures).contains(&n))
        })
        .map(|(name, template)| match captures {
            0 => format!(
                "extract_attributes.{name}: '{template}' captures nothing: the pattern has \
                 no '+' level ($1 is the first '+', '#' captures nothing)"
            ),
            1 => {
                format!("extract_attributes.{name}: '{template}' is not $1 (the pattern's one '+')")
            }
            n => format!(
                "extract_attributes.{name}: '{template}' is not one of $1..${n} \
                 (one per '+' in the pattern)"
            ),
        })
        .collect();
    problems.sort();
    problems
}

#[cfg(test)]
#[path = "mapping_file_test.rs"]
mod tests;
