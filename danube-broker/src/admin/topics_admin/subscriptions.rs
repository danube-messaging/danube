//! Subscription handlers: list, unsubscribe, failure policy, dispatch config and
//! seek.

use crate::admin::DanubeAdminImpl;
use crate::subscription::{
    SubscriptionBackoffStrategy as BrokerSubscriptionBackoffStrategy,
    SubscriptionFailurePolicy as BrokerSubscriptionFailurePolicy,
    SubscriptionPoisonPolicy as BrokerSubscriptionPoisonPolicy,
};
use danube_core::admin_proto::{
    GetSubscriptionDispatchConfigRequest, GetSubscriptionDispatchConfigResponse,
    GetSubscriptionFailurePolicyRequest, GetSubscriptionFailurePolicyResponse,
    SeekSubscriptionRequest, SeekSubscriptionResponse, SetSubscriptionDispatchConfigRequest,
    SetSubscriptionFailurePolicyRequest,
    SubscriptionBackoffStrategy as AdminSubscriptionBackoffStrategy,
    SubscriptionDispatchConfig as AdminSubscriptionDispatchConfig,
    SubscriptionFailurePolicy as AdminSubscriptionFailurePolicy, SubscriptionListResponse,
    SubscriptionPoisonPolicy as AdminSubscriptionPoisonPolicy, SubscriptionRequest,
    SubscriptionResponse, TopicRequest,
};
use danube_core::dispatch_strategy::ConfigDispatchStrategy;

use super::collect_topic_messages;
use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};
use tonic::{Request, Response, Status};
use tracing::trace;

pub(super) async fn list_subscriptions(
    admin: &DanubeAdminImpl,
    request: Request<TopicRequest>,
) -> std::result::Result<Response<SubscriptionListResponse>, tonic::Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Topic(req.name.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;

    trace!(
        topic = %req.name,
        "get the list of subscriptions on the topic"
    );

    let subscriptions = admin
        .resources
        .topic
        .get_subscription_for_topic(&req.name)
        .await;

    let response = SubscriptionListResponse { subscriptions };
    Ok(tonic::Response::new(response))
}

pub(super) async fn unsubscribe(
    admin: &DanubeAdminImpl,
    request: Request<SubscriptionRequest>,
) -> std::result::Result<Response<SubscriptionResponse>, tonic::Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Topic(req.topic.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;

    trace!(
        subscription = %req.subscription,
        topic = %req.topic,
        "unsubscribe subscription from topic"
    );

    let service = admin.broker_service.as_ref();

    let success = match service.unsubscribe(&req.subscription, &req.topic).await {
        Ok(()) => {
            let _ = crate::audit::record_audit_event(
                &admin.resources.store,
                security_context.principal.principal_name(),
                "unsubscribe",
                &req.topic,
                serde_json::json!({ "subscription": req.subscription }),
            )
            .await;
            true
        }
        Err(err) => {
            let status = Status::not_found(format!(
                "Unable to unsubscribe the subscription {} due to error: {}",
                req.subscription, err
            ));
            return Err(status);
        }
    };

    let response = SubscriptionResponse { success };
    Ok(tonic::Response::new(response))
}

pub(super) async fn set_subscription_failure_policy(
    admin: &DanubeAdminImpl,
    request: Request<SetSubscriptionFailurePolicyRequest>,
) -> std::result::Result<Response<SubscriptionResponse>, tonic::Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Topic(req.topic.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;

    trace!(
        topic = %req.topic,
        subscription = %req.subscription,
        "set subscription failure policy"
    );

    let failure_policy = req
        .failure_policy
        .ok_or_else(|| Status::invalid_argument("failure_policy must be provided"))?;

    let lookup = req.topic.trim_start_matches('/');
    let mut dispatch_strategy = admin.resources.topic.get_dispatch_strategy(lookup).await;

    if dispatch_strategy.is_none() {
        if let Some(topic) = admin
            .broker_service
            .topic_registry
            .get_topic(&req.topic)
            .or_else(|| admin.broker_service.topic_registry.get_topic(lookup))
        {
            dispatch_strategy = match topic.dispatch_strategy {
                crate::dispatcher::DispatchStrategy::Reliable => {
                    Some(ConfigDispatchStrategy::Reliable)
                }
                crate::dispatcher::DispatchStrategy::NonReliable => {
                    Some(ConfigDispatchStrategy::NonReliable)
                }
            };
        }
    }

    if dispatch_strategy.is_none() {
        // Allow Raft metadata replication to catch up on followers when topic was just created
        for _ in 0..10 {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            dispatch_strategy = admin.resources.topic.get_dispatch_strategy(lookup).await;
            if dispatch_strategy.is_some() {
                break;
            }
        }
    }

    if !matches!(dispatch_strategy, Some(ConfigDispatchStrategy::Reliable)) {
        return Err(Status::failed_precondition(
            "subscription failure policy can only be configured for reliable topics",
        ));
    }

    let failure_policy = admin_failure_policy_to_broker(failure_policy)?;

    admin
        .resources
        .topic
        .set_subscription_failure_policy(&req.subscription, &req.topic, &failure_policy)
        .await
        .map_err(|err| Status::invalid_argument(err.to_string()))?;

    // Apply immediately on a local owner before returning; remote owners pick it up
    // via the subscription config watcher.
    admin
        .broker_service
        .topic_manager
        .apply_subscription_failure_policy_locally(&req.topic, &req.subscription)
        .await;

    let _ = crate::audit::record_audit_event(
        &admin.resources.store,
        security_context.principal.principal_name(),
        "set_subscription_failure_policy",
        &req.topic,
        serde_json::json!({
            "subscription": req.subscription,
            "max_redelivery_count": failure_policy.max_redelivery_count,
            "poison_policy": format!("{:?}", failure_policy.poison_policy),
        }),
    )
    .await;

    Ok(Response::new(SubscriptionResponse { success: true }))
}

pub(super) async fn get_subscription_failure_policy(
    admin: &DanubeAdminImpl,
    request: Request<GetSubscriptionFailurePolicyRequest>,
) -> std::result::Result<Response<GetSubscriptionFailurePolicyResponse>, tonic::Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Topic(req.topic.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;

    trace!(
        topic = %req.topic,
        subscription = %req.subscription,
        "get subscription failure policy"
    );

    let failure_policy = admin
        .resources
        .topic
        .get_subscription_failure_policy(&req.subscription, &req.topic)
        .await
        .unwrap_or(None);

    let sub_options_val = admin
        .resources
        .topic
        .get_subscription_options(&req.subscription, &req.topic)
        .await
        .unwrap_or(None);

    let subscription_type = if let Some(options_val) = sub_options_val {
        options_val
            .get("subscription_type")
            .and_then(|v| v.as_i64())
            .unwrap_or(0) as i32
    } else {
        0
    };

    Ok(Response::new(GetSubscriptionFailurePolicyResponse {
        failure_policy: failure_policy.map(broker_failure_policy_to_admin),
        subscription_type,
    }))
}

pub(super) async fn set_subscription_dispatch_config(
    admin: &DanubeAdminImpl,
    request: Request<SetSubscriptionDispatchConfigRequest>,
) -> std::result::Result<Response<SubscriptionResponse>, tonic::Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Topic(req.topic.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;

    let dispatch_config = req
        .dispatch_config
        .ok_or_else(|| Status::invalid_argument("dispatch_config is required"))?;

    let max_unacked = dispatch_config.max_unacked_messages as usize;
    if max_unacked < 1 || max_unacked > 10_000 {
        return Err(Status::invalid_argument(
            "max_unacked_messages must be between 1 and 10000",
        ));
    }

    admin
        .resources
        .topic
        .set_subscription_dispatch_config(&req.subscription, &req.topic, max_unacked)
        .await
        .map_err(|e| Status::internal(format!("Failed to set dispatch config: {}", e)))?;

    // Apply immediately on a local owner before returning; remote owners pick it up
    // via the subscription config watcher.
    admin
        .broker_service
        .topic_manager
        .apply_subscription_dispatch_config_locally(&req.topic, &req.subscription)
        .await;

    trace!(
        topic = %req.topic,
        subscription = %req.subscription,
        max_unacked_messages = max_unacked,
        "set subscription dispatch config"
    );

    let _ = crate::audit::record_audit_event(
        &admin.resources.store,
        security_context.principal.principal_name(),
        "set_subscription_dispatch_config",
        &req.topic,
        serde_json::json!({
            "subscription": req.subscription,
            "max_unacked_messages": max_unacked,
        }),
    )
    .await;

    Ok(Response::new(SubscriptionResponse { success: true }))
}

pub(super) async fn get_subscription_dispatch_config(
    admin: &DanubeAdminImpl,
    request: Request<GetSubscriptionDispatchConfigRequest>,
) -> std::result::Result<Response<GetSubscriptionDispatchConfigResponse>, tonic::Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Topic(req.topic.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;

    let max_unacked = admin
        .resources
        .topic
        .get_subscription_dispatch_config(&req.subscription, &req.topic)
        .await
        .map_err(|e| Status::internal(format!("Failed to get dispatch config: {}", e)))?;

    let dispatch_config = max_unacked.map(|max| AdminSubscriptionDispatchConfig {
        max_unacked_messages: max as u32,
    });

    Ok(Response::new(GetSubscriptionDispatchConfigResponse {
        dispatch_config,
    }))
}

pub(super) async fn seek_subscription(
    admin: &DanubeAdminImpl,
    request: Request<SeekSubscriptionRequest>,
) -> std::result::Result<Response<SeekSubscriptionResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();

    enforce_authorization(
        &security_context,
        &Resource::Topic(req.topic.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;

    if req.subscription.trim().is_empty() {
        return Err(Status::invalid_argument("subscription must be provided"));
    }
    // The owner holds the subscription's cursor in memory and must drop it.
    admin.ensure_topic_served_here(&req.topic).await?;

    let resolved_offset = if let Some(to_offset) = req.to_offset {
        to_offset
    } else if let Some(to_ts_ns) = req.to_timestamp_ns {
        let store = admin.resolve_topic_store(&req.topic).await?;
        let head = store.current_offset();
        if head == 0 {
            0
        } else {
            let mut found: Option<u64> = None;
            let mut cursor = 0u64;
            while cursor < head {
                let chunk = collect_topic_messages(&store, cursor, 1_000).await?;
                if chunk.is_empty() {
                    break;
                }
                let last_off = chunk
                    .last()
                    .map(|m| m.msg_id.topic_offset)
                    .unwrap_or(cursor);
                if let Some(m) = chunk.iter().find(|m| m.publish_time >= to_ts_ns) {
                    found = Some(m.msg_id.topic_offset);
                    break;
                }
                cursor = last_off.saturating_add(1);
            }
            found.unwrap_or(head)
        }
    } else {
        return Err(Status::invalid_argument(
            "must specify either to_offset or to_timestamp_ns",
        ));
    };

    admin
        .resources
        .topic
        .set_subscription_next_offset(&req.subscription, &req.topic, resolved_offset)
        .await
        .map_err(|e| Status::internal(format!("failed to persist subscription seek: {e}")))?;

    let trimmed = req.topic.trim_start_matches('/');
    if let Some(topic) = admin
        .broker_service
        .topic_registry
        .get_topic(&req.topic)
        .or_else(|| admin.broker_service.topic_registry.get_topic(trimmed))
    {
        topic.unsubscribe(&req.subscription).await;
    }

    let _ = crate::audit::record_audit_event(
        &admin.resources.store,
        security_context.principal.principal_name(),
        "seek_subscription",
        &req.topic,
        serde_json::json!({
            "subscription": req.subscription,
            "to_offset": req.to_offset,
            "to_timestamp_ns": req.to_timestamp_ns,
            "resolved_offset": resolved_offset,
        }),
    )
    .await;

    Ok(Response::new(SeekSubscriptionResponse {
        success: true,
        topic: req.topic,
        subscription: req.subscription.clone(),
        resolved_offset,
        message: format!(
            "Subscription '{}' cursor reset to deliver starting at offset {}",
            req.subscription, resolved_offset
        ),
    }))
}

fn admin_failure_policy_to_broker(
    failure_policy: AdminSubscriptionFailurePolicy,
) -> Result<BrokerSubscriptionFailurePolicy, Status> {
    let backoff_strategy =
        AdminSubscriptionBackoffStrategy::try_from(failure_policy.backoff_strategy)
            .map_err(|_| Status::invalid_argument("invalid backoff_strategy value"))?;
    let poison_policy = AdminSubscriptionPoisonPolicy::try_from(failure_policy.poison_policy)
        .map_err(|_| Status::invalid_argument("invalid poison_policy value"))?;

    let backoff_strategy = match backoff_strategy {
        AdminSubscriptionBackoffStrategy::Fixed => BrokerSubscriptionBackoffStrategy::Fixed,
        AdminSubscriptionBackoffStrategy::Exponential => {
            BrokerSubscriptionBackoffStrategy::Exponential
        }
    };

    let poison_policy = match poison_policy {
        AdminSubscriptionPoisonPolicy::DeadLetter => BrokerSubscriptionPoisonPolicy::DeadLetter,
        AdminSubscriptionPoisonPolicy::Block => BrokerSubscriptionPoisonPolicy::Block,
        AdminSubscriptionPoisonPolicy::Drop => BrokerSubscriptionPoisonPolicy::Drop,
    };

    Ok(BrokerSubscriptionFailurePolicy {
        max_redelivery_count: failure_policy.max_redelivery_count,
        ack_timeout_ms: failure_policy.ack_timeout_ms,
        base_redelivery_delay_ms: failure_policy.base_redelivery_delay_ms,
        max_redelivery_delay_ms: failure_policy.max_redelivery_delay_ms,
        backoff_strategy,
        dead_letter_topic: failure_policy.dead_letter_topic,
        poison_policy,
    })
}

fn broker_failure_policy_to_admin(
    failure_policy: BrokerSubscriptionFailurePolicy,
) -> AdminSubscriptionFailurePolicy {
    let backoff_strategy = match failure_policy.backoff_strategy {
        BrokerSubscriptionBackoffStrategy::Fixed => AdminSubscriptionBackoffStrategy::Fixed,
        BrokerSubscriptionBackoffStrategy::Exponential => {
            AdminSubscriptionBackoffStrategy::Exponential
        }
    };

    let poison_policy = match failure_policy.poison_policy {
        BrokerSubscriptionPoisonPolicy::DeadLetter => AdminSubscriptionPoisonPolicy::DeadLetter,
        BrokerSubscriptionPoisonPolicy::Block => AdminSubscriptionPoisonPolicy::Block,
        BrokerSubscriptionPoisonPolicy::Drop => AdminSubscriptionPoisonPolicy::Drop,
    };

    AdminSubscriptionFailurePolicy {
        max_redelivery_count: failure_policy.max_redelivery_count,
        ack_timeout_ms: failure_policy.ack_timeout_ms,
        base_redelivery_delay_ms: failure_policy.base_redelivery_delay_ms,
        max_redelivery_delay_ms: failure_policy.max_redelivery_delay_ms,
        backoff_strategy: backoff_strategy as i32,
        dead_letter_topic: failure_policy.dead_letter_topic,
        poison_policy: poison_policy as i32,
    }
}
