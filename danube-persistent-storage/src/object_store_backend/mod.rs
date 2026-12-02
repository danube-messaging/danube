mod config;
mod durable_store;
mod store;

pub(crate) use config::BackendConfig;
pub use config::ObjectStoreBackend;
pub use durable_store::ObjStoreDurable;
pub use store::probe_object_store;
pub(crate) use store::ObjStore;

#[cfg(test)]
mod storage_test;
