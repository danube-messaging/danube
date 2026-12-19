//! `topic branch`: copy a topic's messages up to an offset into a new topic.
//! Sealed segments are shared; the unexported tail is copied through the new
//! topic's owner.

use crate::admin::DanubeAdminImpl;
use danube_core::admin_proto::{BranchTopicRequest, BranchTopicResponse};
use danube_core::proto::DispatchStrategy as CoreDispatchStrategy;

use super::collect_topic_messages;
use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};
use tonic::{Request, Response, Status};

pub(super) async fn branch_topic(
    admin: &DanubeAdminImpl,
    request: Request<BranchTopicRequest>,
) -> std::result::Result<Response<BranchTopicResponse>, Status> {
    let security_context = get_security_context(&request)?;
    let req = request.into_inner();
    let source_topic = crate::broker_service::normalize_topic_path(&req.source_topic)?;
    let target_topic = crate::broker_service::normalize_topic_path(&req.target_topic)?;
    if source_topic == target_topic {
        return Err(Status::invalid_argument(
            "source_topic and target_topic must be different",
        ));
    }

    enforce_authorization(
        &security_context,
        &Resource::Topic(source_topic.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;
    enforce_authorization(
        &security_context,
        &Resource::Topic(target_topic.clone()),
        Permission::ManageTopic,
        &admin.resources.security,
    )
    .await?;

    let source_store = admin.resolve_topic_store(&source_topic).await?;
    let head = source_store.current_offset();

    let target_max_offset: Option<u64> = if let Some(at_off) = req.at_offset {
        if head > 0 {
            Some(at_off.min(head.saturating_sub(1)))
        } else {
            Some(at_off)
        }
    } else if let Some(at_ts_ns) = req.at_timestamp_ns {
        let scan_limit = head.min(5_000) as u32;
        let msgs = collect_topic_messages(&source_store, 0, scan_limit).await?;
        msgs.into_iter()
            .filter(|m| m.publish_time <= at_ts_ns)
            .map(|m| m.msg_id.topic_offset)
            .max()
    } else {
        head.checked_sub(1)
    };

    let storage_factory = admin.broker_service.storage_factory();
    let copied_segments = storage_factory
        .branch_topic_segments(&source_topic, &target_topic, target_max_offset)
        .await
        .map_err(|e| Status::internal(format!("failed to branch segments: {e}")))?;

    let durable_end = if copied_segments > 0 {
        storage_factory
            .list_segment_descriptors(&target_topic, None)
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|d| d.end_offset)
            .max()
    } else {
        None
    };

    let dispatch_strategy = admin
        .broker_service
        .topic_registry
        .get_topic(&source_topic)
        .map(|t| match t.dispatch_strategy {
            crate::dispatcher::DispatchStrategy::NonReliable => CoreDispatchStrategy::NonReliable,
            crate::dispatcher::DispatchStrategy::Reliable => CoreDispatchStrategy::Reliable,
        })
        .unwrap_or(CoreDispatchStrategy::Reliable);

    admin
        .broker_service
        .create_topic(&target_topic, Some(dispatch_strategy), None)
        .await
        .map_err(|e| Status::internal(format!("failed to create branch topic: {e}")))?;

    // The tail not yet in exported segments is copied as new messages. The load
    // manager may place the branch on any broker, so they go through its owner.
    let mut copied_local_messages = 0u64;
    let local_start = durable_end.map(|e| e.saturating_add(1)).unwrap_or(0);
    if let Some(limit_off) = target_max_offset.filter(|limit| {
        matches!(dispatch_strategy, CoreDispatchStrategy::Reliable)
            && local_start <= *limit
            && local_start < head
    }) {
        let count = (limit_off - local_start + 1).min(5_000) as u32;
        let msgs = collect_topic_messages(&source_store, local_start, count).await?;
        for mut msg in msgs {
            if msg.msg_id.topic_offset > limit_off {
                break;
            }
            msg.msg_id.producer_id = 0;
            msg.msg_id.topic_name = target_topic.clone();
            msg.msg_id.topic_offset = 0;
            msg.subscription_name = None;
            admin.publish_to_topic_owner(&target_topic, msg).await?;
            copied_local_messages += 1;
        }
    }

    let _ = crate::audit::record_audit_event(
        &admin.resources.store,
        security_context.principal.principal_name(),
        "branch_topic",
        &target_topic,
        serde_json::json!({
            "source_topic": source_topic,
            "branched_up_to_offset": target_max_offset.unwrap_or(0),
            "copied_segments": copied_segments,
            "copied_local_messages": copied_local_messages,
        }),
    )
    .await;

    Ok(Response::new(BranchTopicResponse {
        success: true,
        source_topic,
        target_topic,
        branched_up_to_offset: target_max_offset.unwrap_or(0),
        copied_segments: copied_segments as u32,
        copied_local_messages,
    }))
}
