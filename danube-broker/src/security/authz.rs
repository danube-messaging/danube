//! Authorization: RBAC types, scoped bindings, and the policy evaluation engine.
//!
//! This module handles:
//! - **Permission** — the action types (Lookup, Produce, Consume, ReadSchema, etc.)
//! - **Resource** — the 5 resource types (Cluster, Broker, Namespace, Topic, SchemaSubject)
//! - **Role** — named set of permissions, persisted in metadata
//! - **Binding** — attaches roles to principals at a specific scope
//! - **Authorizer** — `enforce_authorization()` evaluates bindings across scopes with default-deny

use crate::broker_metrics::{AUTHZ_ALLOW_TOTAL, AUTHZ_DENY_TOTAL};
use crate::resources::SecurityResources;
use crate::security::authn::{Principal, SecurityContext};
use metrics::counter;
use serde::{Deserialize, Serialize};
use tonic::Status;
use tracing::{error, trace, warn};

// ── Types ──────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Permission {
    Lookup,
    Produce,
    Consume,
    Replicate,
    ReadPayload,
    ManageNamespace,
    ManageTopic,
    /// Read schemas (get, list, check compatibility). Implied by Produce, Consume
    /// and ManageSchema, so data-plane clients never need admin rights to resolve
    /// their schema.
    ReadSchema,
    ManageSchema,
    ManageBroker,
    ManageCluster,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Resource {
    Cluster,
    Broker(String),
    Namespace(String),
    Topic(String),
    SchemaSubject(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Role {
    pub(crate) name: String,
    pub(crate) permissions: Vec<Permission>,
    pub(crate) system: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Binding {
    pub(crate) id: String,
    pub(crate) principal_type: String,
    pub(crate) principal_name: String,
    pub(crate) role_names: Vec<String>,
    pub(crate) scope: String,
    pub(crate) resource_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AuthorizationDecision {
    pub(crate) allowed: bool,
    pub(crate) reason: String,
}

impl AuthorizationDecision {
    pub(crate) fn allow(reason: impl Into<String>) -> Self {
        Self {
            allowed: true,
            reason: reason.into(),
        }
    }

    pub(crate) fn deny(reason: impl Into<String>) -> Self {
        Self {
            allowed: false,
            reason: reason.into(),
        }
    }
}

// ── Authorizer ─────────────────────────────────────────────────────────────

/// Map a `Resource` enum to the (scope, resource_name) pair used by `SecurityResources`
/// for binding lookups.
fn resource_to_scope(resource: &Resource) -> (&'static str, String) {
    match resource {
        Resource::Cluster => ("cluster", String::new()),
        Resource::Broker(_) => ("cluster", String::new()),
        Resource::Namespace(ns) => ("namespace", ns.clone()),
        Resource::Topic(topic) => ("topic", topic.clone()),
        Resource::SchemaSubject(subject) => ("schema_subject", subject.clone()),
    }
}

pub(crate) async fn enforce_authorization(
    context: &SecurityContext,
    resource: &Resource,
    permission: Permission,
    security: &SecurityResources,
) -> Result<(), Status> {
    let decision = authorize(context, resource, permission.clone(), security).await;

    let (resource_type, _) = resource_to_scope(resource);
    let perm_str = format!("{:?}", permission);

    if decision.allowed {
        counter!(AUTHZ_ALLOW_TOTAL.name, "resource" => resource_type, "permission" => perm_str)
            .increment(1);
        trace!(
            principal = context.principal.principal_name(),
            principal_type = context.principal.principal_type(),
            resource = ?resource,
            permission = ?permission,
            reason = %decision.reason,
            "authorization allowed"
        );
        Ok(())
    } else {
        counter!(AUTHZ_DENY_TOTAL.name, "resource" => resource_type, "permission" => perm_str)
            .increment(1);
        warn!(
            principal = context.principal.principal_name(),
            principal_type = context.principal.principal_type(),
            resource = ?resource,
            permission = ?permission,
            reason = %decision.reason,
            "authorization denied"
        );
        Err(Status::permission_denied(decision.reason))
    }
}

/// Principals that bypass RBAC: broker-internal, configured super-admins, and
/// anonymous (only created when auth is disabled).
fn bypass_rbac(
    principal: &Principal,
    security: &SecurityResources,
) -> Option<AuthorizationDecision> {
    if matches!(principal, Principal::BrokerInternal { .. }) {
        return Some(AuthorizationDecision::allow(format!(
            "BrokerInternal {} is super-admin",
            principal.principal_name(),
        )));
    }
    if security.is_super_admin(&principal.principal_name()) {
        return Some(AuthorizationDecision::allow(format!(
            "super-admin '{}' (configured in auth.super_admins)",
            principal.principal_name(),
        )));
    }
    if matches!(principal, Principal::Anonymous) {
        return Some(AuthorizationDecision::allow("auth disabled (mode: none)"));
    }
    None
}

/// Permissions that allow reading schemas.
const SCHEMA_READERS: [Permission; 4] = [
    Permission::ReadSchema,
    Permission::ManageSchema,
    Permission::Produce,
    Permission::Consume,
];

/// Authorize a schema read (get, list, check compatibility, topic schema config).
///
/// Schema definitions are cluster metadata, like `Lookup`: any principal holding
/// `Produce`, `Consume`, `ReadSchema` or `ManageSchema` in **any** binding, at any
/// scope, may read them. A scoped lookup would miss a topic-scoped `Produce` binding,
/// because a schema request names a subject, not a topic.
pub(crate) async fn enforce_schema_read(
    context: &SecurityContext,
    security: &SecurityResources,
) -> Result<(), Status> {
    let decision = authorize_schema_read(context, security).await;
    let perm_str = format!("{:?}", Permission::ReadSchema);
    if decision.allowed {
        counter!(AUTHZ_ALLOW_TOTAL.name, "resource" => "schema_subject", "permission" => perm_str)
            .increment(1);
        Ok(())
    } else {
        counter!(AUTHZ_DENY_TOTAL.name, "resource" => "schema_subject", "permission" => perm_str)
            .increment(1);
        warn!(
            principal = context.principal.principal_name(),
            reason = %decision.reason,
            "schema read denied"
        );
        Err(Status::permission_denied(decision.reason))
    }
}

async fn authorize_schema_read(
    context: &SecurityContext,
    security: &SecurityResources,
) -> AuthorizationDecision {
    let principal = &context.principal;
    if let Some(decision) = bypass_rbac(principal, security) {
        return decision;
    }
    let bindings = match security.list_all_bindings().await {
        Ok(b) => b,
        Err(e) => {
            error!("failed to read authorization bindings: {}", e);
            return AuthorizationDecision::deny(format!("authorization check failed: {}", e));
        }
    };
    let (p_type, p_name) = (principal.principal_type(), principal.principal_name());
    for binding in bindings
        .iter()
        .filter(|b| b.principal_type == p_type && b.principal_name == p_name)
    {
        for role_name in &binding.role_names {
            if let Ok(Some(role)) = security.get_role(role_name).await {
                if let Some(p) = SCHEMA_READERS.iter().find(|p| role.permissions.contains(p)) {
                    return AuthorizationDecision::allow(format!(
                        "schema read granted by {:?} in binding '{}' (scope={})",
                        p, binding.id, binding.scope
                    ));
                }
            }
        }
    }
    AuthorizationDecision::deny(format!(
        "no binding grants Produce, Consume, ReadSchema or ManageSchema to {}:{}",
        p_type, p_name
    ))
}

async fn authorize(
    context: &SecurityContext,
    resource: &Resource,
    permission: Permission,
    security: &SecurityResources,
) -> AuthorizationDecision {
    let principal = &context.principal;
    if let Some(decision) = bypass_rbac(principal, security) {
        return decision;
    }

    // Resolve scope for binding lookup
    let (scope, resource_name) = resource_to_scope(resource);

    // Fetch all bindings that could grant access (cluster + parent scopes)
    let bindings = match security
        .list_bindings_for_resource(scope, &resource_name)
        .await
    {
        Ok(b) => b,
        Err(e) => {
            error!("failed to read authorization bindings: {}", e);
            return AuthorizationDecision::deny(format!("authorization check failed: {}", e));
        }
    };

    let p_type = principal.principal_type();
    let p_name = principal.principal_name();

    // Filter bindings matching this principal
    for binding in &bindings {
        if binding.principal_type != p_type || binding.principal_name != p_name {
            continue;
        }

        // Resolve each role referenced by the binding
        for role_name in &binding.role_names {
            match security.get_role(role_name).await {
                Ok(Some(role)) => {
                    if role.permissions.contains(&permission) {
                        return AuthorizationDecision::allow(format!(
                            "granted by binding '{}' via role '{}' (scope={})",
                            binding.id, role.name, binding.scope,
                        ));
                    }
                }
                Ok(None) => {
                    warn!(
                        role = %role_name,
                        binding_id = %binding.id,
                        "binding references non-existent role"
                    );
                }
                Err(e) => {
                    warn!(role = %role_name, "failed to read role: {}", e);
                }
            }
        }
    }

    // No binding granted the permission — default deny
    AuthorizationDecision::deny(format!(
        "no binding grants {:?} on {:?} for {}:{}",
        permission, resource, p_type, p_name,
    ))
}
