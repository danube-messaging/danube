//! The startup (and `--dry-run`) summary of the resolved node, and its warnings.

use super::*;

// ─── Startup summary ────────────────────────────────────────────────────────

/// Values only known after `ServiceConfiguration` has been resolved.
pub(crate) struct ResolvedView<'a> {
    pub(crate) listen: String,
    pub(crate) admin: String,
    pub(crate) advertised: &'a str,
    pub(crate) connect_url: &'a str,
    pub(crate) metrics: Option<String>,
    pub(crate) auth: String,
    pub(crate) wal_root: String,
    /// Edge mode: one line per MQTT mapping.
    pub(crate) edge_mappings: Vec<String>,
}

fn absolute(path: &str) -> String {
    std::path::absolute(path)
        .map(|p| p.display().to_string())
        .unwrap_or_else(|_| path.to_string())
}

/// One aligned `key value` line of the summary.
fn line(out: &mut String, key: &str, value: &str) {
    out.push_str(&format!("  {:<17}{}\n", key, value));
}

/// Human-readable startup summary (printed to stderr) plus safety warnings.
pub(crate) fn render_summary(
    opts: &UpOptions,
    state: &DataDirState,
    view: &ResolvedView,
) -> String {
    let mut out = String::new();

    out.push_str(&format!(
        "\nDanube {} | {} node{}\n",
        env!("CARGO_PKG_VERSION"),
        opts.mode.as_str(),
        if opts.dry_run { " (dry run)" } else { "" }
    ));
    let state_txt = match state {
        DataDirState::Fresh => "new node",
        DataDirState::Existing => "resuming existing node",
        DataDirState::LegacyUnmarked => "resuming existing node (pre-marker data)",
    };
    line(
        &mut out,
        "data dir",
        &format!(
            "{}{}  [{}]",
            absolute(&opts.data_dir),
            if opts.data_dir_defaulted {
                " (default)"
            } else {
                ""
            },
            state_txt
        ),
    );
    line(&mut out, "wal dir", &view.wal_root);
    line(&mut out, "role", opts.node_role.as_str());
    line(&mut out, "listen", &view.listen);
    line(&mut out, "admin", &view.admin);
    line(&mut out, "advertised", view.advertised);
    if view.connect_url != view.advertised {
        line(&mut out, "connect url", view.connect_url);
    }
    line(&mut out, "raft port", &opts.raft_port.to_string());
    if let Some(m) = &view.metrics {
        line(&mut out, "metrics", m);
    }
    line(&mut out, "auth", &view.auth);
    match opts.membership {
        Membership::NotApplicable => {}
        Membership::SingleNode => line(&mut out, "membership", "single-node"),
        Membership::Implicit => line(&mut out, "membership", "single-node (implicit)"),
        Membership::Seeds => line(
            &mut out,
            "membership",
            &format!("seed nodes {}", opts.seed_nodes.join(",")),
        ),
        Membership::Join => line(&mut out, "membership", "join existing cluster"),
    }
    if opts.mode == BrokerMode::Edge {
        edge_lines(&mut out, opts);
        mapping_lines(&mut out, opts, &view.edge_mappings);
    }
    if let Some(rc) = &opts.recovery_config {
        line(
            &mut out,
            "recovery",
            &format!("{} (break-glass override)", rc),
        );
    }

    for warning in warnings(opts, state) {
        out.push_str(&format!("\n  warning: {}\n", warning));
    }
    out
}

/// Where the edge's MQTT mappings come from, then one line each.
fn mapping_lines(out: &mut String, opts: &UpOptions, mappings: &[String]) {
    let source = match (&opts.edge_config, &opts.recovery_config) {
        (Some(file), _) => format!("from {}", absolute(file)),
        (None, Some(_)) => "from --recovery-config".to_string(),
        (None, None) => "default (no --edge-config)".to_string(),
    };
    line(out, "mappings", &source);
    for mapping in mappings {
        line(out, "", &format!("  {mapping}"));
    }
}

/// The edge-mode lines: identity, cloud connection, MQTT listener and
/// security, durability and the disk reserve.
fn edge_lines(out: &mut String, opts: &UpOptions) {
    line(out, "edge name", opts.edge_name.as_deref().unwrap_or("-"));
    line(
        out,
        "cloud",
        opts.cloud_endpoint
            .as_deref()
            .unwrap_or("(from recovery config)"),
    );
    line(out, "cloud tls", &cloud_tls_summary(&opts.cloud_tls));
    let sec = &opts.mqtt_security;
    line(
        out,
        "mqtt",
        &format!(
            "{}{}",
            opts.mqtt_addr.as_deref().unwrap_or(sec.default_listen()),
            match &sec.tls {
                Some(t) if t.client_ca.is_some() => " (TLS, device certificates required)",
                Some(_) => " (TLS)",
                None => "",
            }
        ),
    );
    line(
        out,
        "mqtt auth",
        &format!(
            "{}, devices publish to {}",
            sec.auth.map_or("none", |m| m.as_str()),
            sec.allowed_topics.as_deref().unwrap_or("any mapped topic")
        ),
    );
    line(
        out,
        "mqtt durability",
        &format!("PUBACK after {}", opts.mqtt_durability.as_str()),
    );
    line(
        out,
        "min free disk",
        &match opts.min_free_disk {
            Some(r) => format!("{r} (refuse MQTT below it)"),
            None => "5% (refuse MQTT below it; a --recovery-config value wins)".to_string(),
        },
    );
    line(
        out,
        "wal retention",
        "removed once replicated, keeps 1h / 1 GiB of replicated history per topic",
    );
}

/// One dry-run line for the edge's TLS to the cloud cluster.
fn cloud_tls_summary(tls: &danube_edge::config::CloudTls) -> String {
    match (&tls.ca_cert, &tls.cert) {
        (Some(ca), Some(cert)) => format!("mTLS, CA {ca}, client cert {cert}"),
        (Some(ca), None) => format!("TLS, CA {ca}"),
        (None, Some(_)) => "invalid: a client certificate needs --cloud-ca-cert".to_string(),
        _ => "no CA set (plain, or from --recovery-config)".to_string(),
    }
}

/// Safety warnings shown before the node starts.
pub(crate) fn warnings(opts: &UpOptions, state: &DataDirState) -> Vec<String> {
    let mut w = Vec::new();
    if opts.data_dir_defaulted && *state == DataDirState::Fresh {
        w.push(format!(
            "no --data-dir given; creating a new node in {} (relative to the current directory).\n           \
             Start from the same directory or pass --data-dir to keep this node's data.",
            absolute(&opts.data_dir)
        ));
    }
    if opts.membership == Membership::Implicit && *state == DataDirState::Fresh {
        w.push(
            "no membership flag given; bootstrapping a NEW single-node cluster.\n           \
             Pass --seed-nodes to form a multi-node cluster, --join to join a running one,\n           \
             or --single-node to confirm and silence this warning."
                .to_string(),
        );
    }
    if opts.membership == Membership::Join
        && opts.admin_addr.is_none()
        && *state == DataDirState::Fresh
    {
        w.push(
            "--join without --admin-listen: the shared --listen port only opens after this node \
             becomes a member,\n           so `danube cluster node add --node-addr ...` cannot reach it. \
             Add --admin-listen <ADDR> (e.g. 0.0.0.0:50051)."
                .to_string(),
        );
    }
    if opts.mode == BrokerMode::Edge && opts.recovery_config.is_none() {
        use danube_edge::config::MqttAuthMode;
        let sec = &opts.mqtt_security;
        let listen = opts.mqtt_addr.as_deref().unwrap_or(sec.default_listen());
        let loopback = listen.starts_with("127.")
            || listen.starts_with("[::1]")
            || listen.starts_with("localhost:");
        let auth = sec.auth.unwrap_or_default();
        if auth == MqttAuthMode::None && !loopback {
            w.push(format!(
                "MQTT on {listen} accepts any device (--mqtt-auth none). Use --mqtt-auth jwt or mtls \
                 outside a trusted network."
            ));
        }
        if opts
            .cloud_endpoint
            .as_deref()
            .is_some_and(|e| e.starts_with("https://"))
            && opts.cloud_tls.ca_cert.is_none()
        {
            w.push(
                "https cloud endpoint without --cloud-ca-cert: the edge trusts no system roots, so \
                 it cannot verify the cluster. Pass the cluster CA (or the system bundle)."
                    .to_string(),
            );
        }
        if auth == MqttAuthMode::Jwt && sec.tls.is_none() && !loopback {
            w.push(
                "--mqtt-auth jwt without --mqtt-tls-cert: device tokens cross the network in clear text."
                    .to_string(),
            );
        }
    }
    if *state != DataDirState::Fresh && opts.membership == Membership::Seeds {
        w.push(
            "data directory already holds Raft state; --seed-nodes is only used on first boot \
             and the node resumes its existing membership."
                .to_string(),
        );
    }
    w
}
