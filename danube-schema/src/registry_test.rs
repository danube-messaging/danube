use super::*;
use danube_core::metadata::MemoryStore;
use std::sync::Arc;

const USER_V1: &str =
    r#"{"type":"object","properties":{"name":{"type":"string"}},"required":["name"]}"#;
const USER_V2: &str = r#"{"type":"object","properties":{"name":{"type":"string"},"email":{"type":"string"}},"required":["name"]}"#;
const USER_BREAKING: &str = r#"{"type":"object","properties":{"name":{"type":"string"},"email":{"type":"string"}},"required":["name","email"]}"#;

async fn registry() -> SchemaRegistry {
    let store = MemoryStore::new().await.unwrap();
    SchemaRegistry::new(SchemaResources::new(Arc::new(store)))
}

async fn register(
    reg: &SchemaRegistry,
    subject: &str,
    ty: &str,
    def: &str,
) -> SchemaResult<RegisterOutcome> {
    reg.register_schema(
        subject,
        ty,
        def.as_bytes(),
        "d".into(),
        "me".into(),
        vec!["t".into()],
    )
    .await
}

#[tokio::test]
async fn get_returns_the_exact_registered_bytes() {
    let reg = registry().await;
    let pretty =
        "{\n  \"type\": \"object\",\n  \"properties\": { \"name\": { \"type\": \"string\" } }\n}";
    let out = register(&reg, "users", "json_schema", pretty)
        .await
        .unwrap();

    let latest = reg.get_latest("users").await.unwrap();
    assert_eq!(latest.version.schema_def.raw_bytes(), pretty.as_bytes());
    let by_id = reg.get_by_id(out.schema_id, Some(1)).await.unwrap();
    assert_eq!(by_id.version.schema_def.raw_bytes(), pretty.as_bytes());
    assert_eq!(by_id.subject.subject, "users");
}

#[tokio::test]
async fn versions_share_the_schema_id_and_formatting_dedupes() {
    let reg = registry().await;
    let v1 = register(&reg, "users", "json_schema", USER_V1)
        .await
        .unwrap();
    assert!(v1.is_new_version);
    assert_eq!(v1.version, 1);

    // Same schema, different whitespace and key order: same version.
    let reformatted = r#"{ "required": ["name"], "properties": { "name": { "type": "string" } }, "type": "object" }"#;
    let again = register(&reg, "users", "json_schema", reformatted)
        .await
        .unwrap();
    assert!(!again.is_new_version);
    assert_eq!((again.schema_id, again.version), (v1.schema_id, 1));

    let v2 = register(&reg, "users", "json_schema", USER_V2)
        .await
        .unwrap();
    assert_eq!((v2.schema_id, v2.version), (v1.schema_id, 2));
    assert_ne!(
        v1.schema_id,
        register(&reg, "orders", "string", "")
            .await
            .unwrap()
            .schema_id
    );
}

#[tokio::test]
async fn incompatible_change_is_rejected_by_default_backward_mode() {
    let reg = registry().await;
    register(&reg, "users", "json_schema", USER_V1)
        .await
        .unwrap();
    let err = register(&reg, "users", "json_schema", USER_BREAKING)
        .await
        .unwrap_err();
    assert!(matches!(err, SchemaError::Incompatible(_)), "{:?}", err);
    assert!(
        err.to_string()
            .contains("field 'email' is required by the new schema"),
        "{}",
        err
    );

    reg.set_compatibility_mode("users", CompatibilityMode::None)
        .await
        .unwrap();
    register(&reg, "users", "json_schema", USER_BREAKING)
        .await
        .unwrap();
}

#[tokio::test]
async fn subject_type_cannot_change() {
    let reg = registry().await;
    register(&reg, "s", "string", "").await.unwrap();
    let err = register(&reg, "s", "number", "").await.unwrap_err();
    assert!(matches!(err, SchemaError::Incompatible(_)));
}

#[tokio::test]
async fn invalid_requests_are_invalid_argument() {
    let reg = registry().await;
    let cases: Vec<(&str, &str, Vec<u8>)> = vec![
        ("s", "protobuf", b"syntax = \"proto3\";".to_vec()),
        ("s", "json", b"{}".to_vec()),
        ("s", "json_schema", b"{not json".to_vec()),
        ("s", "avro", br#"{"type":"nope"}"#.to_vec()),
        ("s", "string", b"something".to_vec()),
        ("s", "json_schema", vec![b' '; MAX_SCHEMA_BYTES + 1]),
        ("", "string", vec![]),
        ("_global", "string", vec![]),
        ("a/b", "string", vec![]),
        ("a..b", "string", vec![]),
        ("a b", "string", vec![]),
    ];
    for (subject, ty, def) in cases {
        let err = reg
            .register_schema(subject, ty, &def, String::new(), String::new(), vec![])
            .await
            .unwrap_err();
        assert!(
            matches!(err, SchemaError::InvalidArgument(_)),
            "{} {}: {:?}",
            subject,
            ty,
            err
        );
    }
}

#[tokio::test]
async fn primitive_types_register_with_empty_definition() {
    let reg = registry().await;
    for ty in ["bytes", "string", "number"] {
        let out = register(&reg, &format!("p-{}", ty), ty, "").await.unwrap();
        let got = reg.get_latest(&format!("p-{}", ty)).await.unwrap();
        assert_eq!(got.version.schema_def.schema_type().as_str(), ty);
        assert!(got.version.schema_def.raw_bytes().is_empty());
        assert_eq!(out.version, 1);
    }
}

#[tokio::test]
async fn list_subjects_hides_reserved_and_soft_deleted() {
    let reg = registry().await;
    register(&reg, "a", "string", "").await.unwrap();
    register(&reg, "b", "string", "").await.unwrap();
    reg.delete_subject("b", false).await.unwrap();
    let names: Vec<String> = reg
        .list_subjects()
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.subject.subject)
        .collect();
    assert_eq!(names, vec!["a".to_string()]);
}

#[tokio::test]
async fn soft_delete_hides_version_but_keeps_it_readable_by_id() {
    let reg = registry().await;
    let v1 = register(&reg, "users", "json_schema", USER_V1)
        .await
        .unwrap();
    register(&reg, "users", "json_schema", USER_V2)
        .await
        .unwrap();

    reg.delete_version("users", 2, false).await.unwrap();
    assert_eq!(reg.get_latest("users").await.unwrap().version.version, 1);
    let versions: Vec<u32> = reg
        .list_versions("users")
        .await
        .unwrap()
        .iter()
        .map(|r| r.version.version)
        .collect();
    assert_eq!(versions, vec![1]);
    // Data written with v2 stays decodable.
    let v2 = reg.get_by_id(v1.schema_id, Some(2)).await.unwrap();
    assert_eq!(v2.version.schema_def.raw_bytes(), USER_V2.as_bytes());
    // Soft delete is idempotent.
    reg.delete_version("users", 2, false).await.unwrap();

    // Re-registering the deleted schema creates a new version (no dedupe on deleted).
    let again = register(&reg, "users", "json_schema", USER_V2)
        .await
        .unwrap();
    assert_eq!((again.version, again.is_new_version), (3, true));
}

#[tokio::test]
async fn re_registering_after_soft_deleting_everything_keeps_the_schema_id() {
    let reg = registry().await;
    let v1 = register(&reg, "users", "json_schema", USER_V1)
        .await
        .unwrap();
    register(&reg, "users", "json_schema", USER_V2)
        .await
        .unwrap();
    reg.delete_subject("users", false).await.unwrap();
    assert!(matches!(
        reg.get_latest("users").await,
        Err(SchemaError::NotFound(_))
    ));

    // Would be backward-incompatible with v2, but nothing is active: no check.
    let next = register(&reg, "users", "json_schema", USER_BREAKING)
        .await
        .unwrap();
    assert_eq!(next.schema_id, v1.schema_id);
    assert_eq!(next.version, 3);
    assert!(reg.get_by_id(v1.schema_id, Some(1)).await.is_ok());
}

#[tokio::test]
async fn permanent_delete_of_last_version_removes_subject_and_id() {
    let reg = registry().await;
    let v1 = register(&reg, "users", "json_schema", USER_V1)
        .await
        .unwrap();
    register(&reg, "users", "json_schema", USER_V2)
        .await
        .unwrap();

    let out = reg.delete_version("users", 1, true).await.unwrap();
    assert!(!out.subject_removed);
    assert!(matches!(
        reg.get_by_id(v1.schema_id, Some(1)).await,
        Err(SchemaError::NotFound(_))
    ));
    assert_eq!(reg.get_latest("users").await.unwrap().version.version, 2);

    let out = reg.delete_version("users", 2, true).await.unwrap();
    assert!(out.subject_removed);
    assert!(matches!(
        reg.subject("users").await,
        Err(SchemaError::NotFound(_))
    ));
    assert!(matches!(
        reg.get_by_id(v1.schema_id, None).await,
        Err(SchemaError::NotFound(_))
    ));

    // The name is free again and gets a new id.
    let fresh = register(&reg, "users", "json_schema", USER_V1)
        .await
        .unwrap();
    assert_ne!(fresh.schema_id, v1.schema_id);
    assert_eq!(fresh.version, 1);
}

#[tokio::test]
async fn permanent_subject_delete_removes_everything() {
    let reg = registry().await;
    let v1 = register(&reg, "users", "json_schema", USER_V1)
        .await
        .unwrap();
    register(&reg, "users", "json_schema", USER_V2)
        .await
        .unwrap();
    reg.delete_subject("users", true).await.unwrap();
    assert!(matches!(
        reg.subject("users").await,
        Err(SchemaError::NotFound(_))
    ));
    assert!(matches!(
        reg.get_by_id(v1.schema_id, Some(2)).await,
        Err(SchemaError::NotFound(_))
    ));
    assert!(reg
        .resources()
        .list_subject_names()
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn missing_things_are_not_found() {
    let reg = registry().await;
    assert!(matches!(
        reg.get_latest("nope").await,
        Err(SchemaError::NotFound(_))
    ));
    assert!(matches!(
        reg.get_by_id(99, None).await,
        Err(SchemaError::NotFound(_))
    ));
    register(&reg, "s", "string", "").await.unwrap();
    assert!(matches!(
        reg.delete_version("s", 9, false).await,
        Err(SchemaError::NotFound(_))
    ));
    assert!(matches!(
        reg.check_compatibility("nope", "string", b"", None).await,
        Err(SchemaError::NotFound(_))
    ));
}

#[tokio::test]
async fn check_compatibility_uses_override_mode() {
    let reg = registry().await;
    register(&reg, "users", "json_schema", USER_V1)
        .await
        .unwrap();
    let r = reg
        .check_compatibility("users", "json_schema", USER_BREAKING.as_bytes(), None)
        .await
        .unwrap();
    assert!(!r.is_compatible);
    let r = reg
        .check_compatibility(
            "users",
            "json_schema",
            USER_BREAKING.as_bytes(),
            Some(CompatibilityMode::Forward),
        )
        .await
        .unwrap();
    assert!(r.is_compatible);
}

#[tokio::test]
async fn concurrent_registrations_never_lose_a_version() {
    let reg = registry().await;
    reg.register_schema(
        "c",
        "json_schema",
        br#"{"type":"object"}"#,
        String::new(),
        String::new(),
        vec![],
    )
    .await
    .unwrap();
    reg.set_compatibility_mode("c", CompatibilityMode::None)
        .await
        .unwrap();

    let mut handles = Vec::new();
    for i in 0..8 {
        let reg = reg.clone();
        handles.push(tokio::spawn(async move {
            let def = format!(
                r#"{{"type":"object","title":"t{}","maxProperties":{}}}"#,
                i,
                i + 10
            );
            reg.register_schema(
                "c",
                "json_schema",
                def.as_bytes(),
                String::new(),
                String::new(),
                vec![],
            )
            .await
            .map(|o| (o.version, def))
        }));
    }
    let mut seen = std::collections::BTreeMap::new();
    for h in handles {
        let (version, def) = h.await.unwrap().unwrap();
        assert!(
            seen.insert(version, def).is_none(),
            "version {} handed out twice",
            version
        );
    }
    for (version, def) in seen {
        let stored = reg.get_version("c", version).await.unwrap();
        assert_eq!(stored.version.schema_def.raw_bytes(), def.as_bytes());
    }
}
