use anyhow::{Context, Result};
use danube_client::SchemaType;
use std::fs;
use std::path::Path;

/// Load schema file from disk.
pub fn load_schema_file<P: AsRef<Path>>(path: P) -> Result<Vec<u8>> {
    fs::read(path.as_ref())
        .with_context(|| format!("Failed to read schema file: {:?}", path.as_ref()))
}

/// Parse the schema locally (same rules as the registry), so a bad file fails
/// before anything is sent.
pub fn validate_schema_format(data: &[u8], schema_type: SchemaType) -> Result<()> {
    danube_schema::parse_schema(schema_type.as_str(), data)
        .map(|_| ())
        .map_err(|e| anyhow::anyhow!("invalid {} schema: {}", schema_type, e))
}
