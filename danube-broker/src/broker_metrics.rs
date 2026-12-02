use metrics_exporter_prometheus::PrometheusBuilder;
use tracing::info;

pub(crate) struct Metric {
    pub name: &'static str,
    description: &'static str,
}

pub(crate) const COUNTERS: [Metric; 21] = [
    TOPIC_MESSAGES_IN_TOTAL,
    TOPIC_BYTES_IN_TOTAL,
    CONSUMER_MESSAGES_OUT_TOTAL,
    CONSUMER_BYTES_OUT_TOTAL,
    BROKER_ASSIGNMENTS_TOTAL,
    BROKER_RPC_TOTAL,
    CLIENT_REDIRECTS_TOTAL,
    PRODUCER_SEND_TOTAL,
    DISPATCHER_HEARTBEAT_POLLS_TOTAL,
    DISPATCHER_NOTIFIER_POLLS_TOTAL,
    SUBSCRIPTION_NACK_TOTAL,
    SUBSCRIPTION_REDELIVERY_TOTAL,
    SUBSCRIPTION_ACK_TIMEOUT_TOTAL,
    SUBSCRIPTION_RETRY_EXHAUSTED_TOTAL,
    SUBSCRIPTION_DLQ_TOTAL,
    SCHEMA_VALIDATION_TOTAL,
    SCHEMA_VALIDATION_FAILURES_TOTAL,
    REBALANCING_MOVES_TOTAL,
    REBALANCING_FAILURES_TOTAL,
    AUTHZ_ALLOW_TOTAL,
    AUTHZ_DENY_TOTAL,
];
pub(crate) const GAUGES: [Metric; 10] = [
    BROKER_TOPICS_OWNED,
    TOPIC_ACTIVE_PRODUCERS,
    TOPIC_ACTIVE_CONSUMERS,
    LEADER_ELECTION_STATE,
    TOPIC_ACTIVE_SUBSCRIPTIONS,
    SUBSCRIPTION_ACTIVE_CONSUMERS,
    SUBSCRIPTION_LAG_MESSAGES,
    SUBSCRIPTION_PENDING_REDELIVERY,
    SUBSCRIPTION_TERMINAL_BLOCKED,
    CLUSTER_IMBALANCE_CV,
];
pub(crate) const HISTOGRAMS: [Metric; 3] = [
    PRODUCER_SEND_LATENCY_MS,
    TOPIC_MESSAGE_SIZE_BYTES,
    REBALANCING_CYCLE_DURATION_SECONDS,
];

// SECURITY Metrics ------------------------

pub(crate) const AUTHZ_ALLOW_TOTAL: Metric = Metric {
    name: "danube_authz_allow_total",
    description: "Total number of successful authorization decisions",
};

pub(crate) const AUTHZ_DENY_TOTAL: Metric = Metric {
    name: "danube_authz_deny_total",
    description: "Total number of denied authorization decisions",
};

// BROKER Metrics --------------------------

pub(crate) const BROKER_TOPICS_OWNED: Metric = Metric {
    name: "danube_broker_topics_owned",
    description: "Total number of topics served by broker",
};

pub(crate) const BROKER_ASSIGNMENTS_TOTAL: Metric = Metric {
    name: "danube_broker_assignments_total",
    description: "Total number of topic assignment operations performed (assign/unassign)",
};

pub(crate) const LEADER_ELECTION_STATE: Metric = Metric {
    name: "danube_leader_election_state",
    description: "Leader election state of this broker (0=follower,1=leader)",
};

pub(crate) const BROKER_RPC_TOTAL: Metric = Metric {
    name: "danube_broker_rpc_total",
    description: "Total RPC requests handled by the broker",
};

pub(crate) const CLIENT_REDIRECTS_TOTAL: Metric = Metric {
    name: "danube_client_redirects_total",
    description: "Total number of client redirects suggested by the broker during lookup",
};

pub(crate) const TOPIC_ACTIVE_SUBSCRIPTIONS: Metric = Metric {
    name: "danube_topic_active_subscriptions",
    description: "Total number of subscriptions per topic",
};

pub(crate) const SUBSCRIPTION_ACTIVE_CONSUMERS: Metric = Metric {
    name: "danube_subscription_active_consumers",
    description: "Total number of active consumers per subscription",
};

pub(crate) const SUBSCRIPTION_LAG_MESSAGES: Metric = Metric {
    name: "danube_subscription_lag_messages",
    description: "Number of messages the subscription is behind the topic WAL head",
};

pub(crate) const SUBSCRIPTION_NACK_TOTAL: Metric = Metric {
    name: "danube_subscription_nack_total",
    description: "Total number of negative acknowledgments accepted for a reliable subscription",
};

pub(crate) const SUBSCRIPTION_REDELIVERY_TOTAL: Metric = Metric {
    name: "danube_subscription_redelivery_total",
    description:
        "Total number of retry deliveries successfully re-sent for a reliable subscription",
};

pub(crate) const SUBSCRIPTION_ACK_TIMEOUT_TOTAL: Metric = Metric {
    name: "danube_subscription_ack_timeout_total",
    description: "Total number of ack timeouts detected for a reliable subscription",
};

pub(crate) const SUBSCRIPTION_RETRY_EXHAUSTED_TOTAL: Metric = Metric {
    name: "danube_subscription_retry_exhausted_total",
    description: "Total number of times a reliable subscription exhausted retry attempts and entered terminal poison handling",
};

pub(crate) const SUBSCRIPTION_DLQ_TOTAL: Metric = Metric {
    name: "danube_subscription_dlq_total",
    description: "Total number of messages successfully routed to a dead letter topic for a reliable subscription",
};

pub(crate) const SUBSCRIPTION_PENDING_REDELIVERY: Metric = Metric {
    name: "danube_subscription_pending_redelivery",
    description:
        "Whether a reliable subscription currently has a message waiting for redelivery (0 or 1)",
};

pub(crate) const SUBSCRIPTION_TERMINAL_BLOCKED: Metric = Metric {
    name: "danube_subscription_terminal_blocked",
    description: "Whether a reliable subscription is currently blocked on a retry-exhausted poison message (0 or 1)",
};

// DISPATCHER Metrics --------------------------

pub(crate) const DISPATCHER_HEARTBEAT_POLLS_TOTAL: Metric = Metric {
    name: "danube_dispatcher_heartbeat_polls_total",
    description:
        "Total number of polls triggered by the heartbeat watchdog (indicates missed notifications)",
};

pub(crate) const DISPATCHER_NOTIFIER_POLLS_TOTAL: Metric = Metric {
    name: "danube_dispatcher_notifier_polls_total",
    description: "Total number of polls triggered by notifier (normal fast path)",
};

// TOPIC Metrics --------------------------

pub(crate) const TOPIC_MESSAGES_IN_TOTAL: Metric = Metric {
    name: "danube_topic_messages_in_total",
    description: "Total messages published to the topic (msg).",
};

pub(crate) const TOPIC_BYTES_IN_TOTAL: Metric = Metric {
    name: "danube_topic_bytes_in_total",
    description: "Total bytes published to the topic (bytes)",
};

pub(crate) const TOPIC_MESSAGE_SIZE_BYTES: Metric = Metric {
    name: "danube_topic_message_size_bytes",
    description: "Distribution of incoming message sizes per topic (bytes)",
};

pub(crate) const TOPIC_ACTIVE_PRODUCERS: Metric = Metric {
    name: "danube_topic_active_producers",
    description: "Total number of producers per topic",
};

pub(crate) const TOPIC_ACTIVE_CONSUMERS: Metric = Metric {
    name: "danube_topic_active_consumers",
    description: "Total number of consumers per topic",
};

// SCHEMA Metrics --------------------------

pub(crate) const SCHEMA_VALIDATION_TOTAL: Metric = Metric {
    name: "danube_schema_validation_total",
    description: "Total number of schema validation attempts",
};

pub(crate) const SCHEMA_VALIDATION_FAILURES_TOTAL: Metric = Metric {
    name: "danube_schema_validation_failures_total",
    description: "Total number of schema validation failures",
};

// PRODUCER Metrics --------------------------

pub(crate) const PRODUCER_SEND_LATENCY_MS: Metric = Metric {
    name: "danube_producer_send_latency_ms",
    description: "End-to-end producer send latency in milliseconds (broker-side).",
};

pub(crate) const PRODUCER_SEND_TOTAL: Metric = Metric {
    name: "danube_producer_send_total",
    description: "Total producer send attempts at the broker API boundary",
};

// CONSUMER Metrics --------------------------

pub(crate) const CONSUMER_MESSAGES_OUT_TOTAL: Metric = Metric {
    name: "danube_consumer_messages_out_total",
    description: "Total messages delivered to consumer (msg).",
};

pub(crate) const CONSUMER_BYTES_OUT_TOTAL: Metric = Metric {
    name: "danube_consumer_bytes_out_total",
    description: "Total bytes delivered to consumer (bytes)",
};

// REBALANCING Metrics (Phase 3) --------------------------

pub(crate) const REBALANCING_MOVES_TOTAL: Metric = Metric {
    name: "danube_rebalancing_moves_total",
    description: "Total number of topic rebalancing moves executed",
};

pub(crate) const REBALANCING_FAILURES_TOTAL: Metric = Metric {
    name: "danube_rebalancing_failures_total",
    description: "Total number of failed rebalancing move attempts",
};

pub(crate) const CLUSTER_IMBALANCE_CV: Metric = Metric {
    name: "danube_cluster_imbalance_cv",
    description: "Current cluster load imbalance coefficient of variation (CV). Lower is better, 0 is perfectly balanced.",
};

pub(crate) const REBALANCING_CYCLE_DURATION_SECONDS: Metric = Metric {
    name: "danube_rebalancing_cycle_duration_seconds",
    description: "Duration of rebalancing cycle execution in seconds",
};

pub(crate) fn init_metrics(prom_addr: Option<std::net::SocketAddr>, broker_id: u64) {
    info!("initializing metrics exporter");

    let store = crate::telemetry_ring::BrokerTelemetryStore::global();
    let prom_recorder: Option<Box<dyn metrics::Recorder + Send + Sync>> =
        if let Some(addr) = prom_addr {
            match PrometheusBuilder::new()
                .with_http_listener(addr)
                .add_global_label("broker", broker_id.to_string())
                .build()
            {
                Ok((recorder, exporter)) => {
                    tokio::spawn(async move {
                        if let Err(e) = exporter.await {
                            tracing::warn!(error = ?e, "Prometheus HTTP exporter terminated");
                        }
                    });
                    info!("Prometheus exporter listening on {}", addr);
                    Some(Box::new(recorder))
                }
                Err(e) => {
                    tracing::warn!(
                        %addr,
                        error = %e,
                        "failed to start Prometheus exporter (port in use?), \
                         broker continues without metrics scraping"
                    );
                    None
                }
            }
        } else {
            None
        };

    let recorder = crate::telemetry_ring::TelemetryRecorder::new(store, prom_recorder);
    if let Err(e) = metrics::set_global_recorder(recorder) {
        tracing::warn!(error = %e, "metrics global recorder already initialized");
    }

    for name in COUNTERS {
        register_counter(name)
    }

    for name in GAUGES {
        register_gauge(name)
    }

    for name in HISTOGRAMS {
        register_histogram(name)
    }
}

/// Registers a counter with the given name.
fn register_counter(metric: Metric) {
    metrics::describe_counter!(metric.name, metric.description);
    let _counter = metrics::counter!(metric.name);
}

/// Registers a gauge with the given name.
fn register_gauge(metric: Metric) {
    metrics::describe_gauge!(metric.name, metric.description);
    let _gauge = metrics::gauge!(metric.name);
}

/// Registers a histogram with the given name.
fn register_histogram(metric: Metric) {
    metrics::describe_histogram!(metric.name, metric.description);
    let _histogram = metrics::histogram!(metric.name);
}
