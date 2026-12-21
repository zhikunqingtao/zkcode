//! Persistent service switches, independent from each capability's preference.

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use futures::future::BoxFuture;
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use super::{ManagerError, McpClientManager};
use crate::sse::lock;
use crate::{McpConnectionStatus, McpServerConfig};

// Service-level opt-ins from McpCapabilityRegistryService.DEFAULT_DISABLED_SERVERS.
// Individual capability preferences stay intact. Unknown services keep their
// configured behavior instead of falling under a broad market-* filter.
fn enabled_by_default(name: &str) -> bool {
    !matches!(
        name,
        "github"
            | "context7"
            | "alibaba-cloud-ops"
            | "market-cmgjmcp00075019"
            | "market-cmgjmcp00074976"
            | "market-cmgjmcp00074980"
            | "market-cmgjmcp00075121"
            | "market-cmgjmcp00074946"
            | "market-cmgjmcp00074975"
            | "market-cmgjmcp00075341"
            | "arxiv_paper"
            | "market-cmgjmcp00075018"
            | "market-cmgjmcp00074959"
            | "market-cmgjmcp00075146"
            | "market-cmgjmcp00075054"
            | "market-cmgjmcp00075060"
    )
}

/// Host persistence port. A failed save must leave the prior value intact.
pub trait McpServicePreferenceStore: Send + Sync {
    /// Load explicit preferences; services without one use the host default.
    fn load(&self) -> BoxFuture<'_, Result<BTreeMap<String, bool>, String>>;
    /// Atomically replace the complete preference map.
    fn save(&self, values: BTreeMap<String, bool>) -> BoxFuture<'_, Result<(), String>>;
}

pub(super) struct ServiceState {
    pub preferences: Mutex<BTreeMap<String, bool>>,
    pub store: Option<Arc<dyn McpServicePreferenceStore>>,
    pub loaded: AtomicBool,
    pub mutation: tokio::sync::Mutex<()>,
    pub directory: Mutex<BTreeMap<String, super::PublishedDirectory>>,
    pub configs: Mutex<BTreeMap<String, McpServerConfig>>,
    pub registry_configs: Mutex<HashSet<String>>,
    pub cancellations: Mutex<BTreeMap<String, CancellationToken>>,
}

impl ServiceState {
    pub fn new(store: Option<Arc<dyn McpServicePreferenceStore>>) -> Self {
        Self {
            loaded: AtomicBool::new(store.is_none()),
            store,
            preferences: Mutex::default(),
            mutation: tokio::sync::Mutex::new(()),
            directory: Mutex::default(),
            configs: Mutex::default(),
            registry_configs: Mutex::default(),
            cancellations: Mutex::default(),
        }
    }
}

/// Secret-free authoritative service view for the management UI.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct McpServiceView {
    /// Stable server key shared by connection and capability catalogs.
    pub name: String,
    /// Transport type, without command arguments, headers or credentials.
    pub transport: String,
    /// Configuration provenance assigned by the host.
    pub scope: String,
    /// Service preference; tool preferences remain independent.
    pub enabled: bool,
    /// Observed state, distinct from enabled intent.
    pub status: String,
    /// Currently callable, policy-filtered tools.
    pub tool_count: usize,
    tools: Vec<ServiceTool>,
}

/// Management honors the same catalog as the model, without forwarding
/// remote descriptions, schemas, command arguments or connection settings.
#[derive(Debug, Clone, Serialize)]
struct ServiceTool {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
}

impl McpClientManager {
    /// Load preferences before any transport can start. Invalid storage fails closed.
    /// # Errors
    /// Unavailable or malformed durable preferences fail closed.
    pub async fn load_service_preferences(&self) -> Result<(), ManagerError> {
        let _change = self.services.mutation.lock().await;
        if self.services.loaded.load(Ordering::Acquire) {
            return Ok(());
        }
        if let Some(store) = &self.services.store {
            let values = store
                .load()
                .await
                .map_err(|_| ManagerError::ServiceStorageUnavailable)?;
            *lock(&self.services.preferences) = values;
        }
        self.services.loaded.store(true, Ordering::Release);
        Ok(())
    }

    /// Effective service gate, used by all connection and publication paths.
    #[must_use]
    pub fn is_service_enabled(&self, name: &str) -> bool {
        self.services.loaded.load(Ordering::Acquire)
            && self
                .scope_context
                .as_ref()
                .is_none_or(|context| !context.cancel.is_cancelled())
            && self.scope_parent.as_ref().is_none_or(|parent| {
                parent
                    .upgrade()
                    .is_some_and(|parent| !parent.shutdown_done.load(Ordering::Acquire)
                        && parent.is_service_enabled(name))
            })
            // A child can restrict its parent further. Do not apply root
            // defaults a second time after a parent's explicit opt-in.
            && lock(&self.services.preferences)
                .get(name)
                .copied()
                .unwrap_or_else(|| self.scope_parent.is_some() || enabled_by_default(name))
    }

    /// A diagnostic connection obeys the same disable/cancellation gate as a
    /// persistent service and is always closed before returning.
    /// # Errors
    /// Disabled services, invalid registry configuration and failed probes return errors.
    pub async fn probe_registry_service(
        &self,
        definition: &crate::McpCapabilityDefinition,
    ) -> Result<bool, ManagerError> {
        self.load_service_preferences().await?;
        let name = definition.extract_server_key();
        let cancel = {
            let _directory = lock(&self.services.directory);
            if !self.is_service_enabled(&name) {
                return Err(ManagerError::ServiceDisabled(name));
            }
            lock(&self.services.cancellations)
                .entry(name.clone())
                .or_default()
                .clone()
        };
        tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(ManagerError::ServiceDisabled(name)),
            result = tokio::time::timeout(std::time::Duration::from_secs(5), crate::security::validate_capability_destination(definition)) => {
                result.map_err(|_| ManagerError::UnsafeCapabilityEndpoint("MCP destination validation timed out".into()))?
                    .map_err(|error| ManagerError::UnsafeCapabilityEndpoint(error.to_string()))?;
            }
        }
        let connection = self.new_connection(self.build_resolved_config_from_registry(definition));
        tokio::select! {
            biased;
            () = cancel.cancelled() => { connection.close().await; return Err(ManagerError::ServiceDisabled(name)); }
            () = connection.connect() => {}
        }
        let alive = connection.is_alive();
        connection.close().await;
        if cancel.is_cancelled() {
            return Err(ManagerError::ServiceDisabled(name));
        }
        Ok(alive)
    }

    pub(super) fn service_configs(&self) -> BTreeMap<String, McpServerConfig> {
        let mut configs = BTreeMap::new();
        if let Some(registry) = &self.registry {
            for definition in registry.list_all() {
                let name = definition.extract_server_key();
                configs.entry(name.clone()).or_insert_with(|| {
                    if self.is_service_enabled(&name) {
                        self.build_resolved_config_from_registry(&definition)
                    } else {
                        // Show inactive services without reading their provider keys.
                        Self::build_config_from_registry_with(&definition, &|_: &str| None)
                    }
                });
            }
        }
        for config in self
            .static_configs
            .iter()
            .cloned()
            .chain(self.resolver.resolve_all())
        {
            configs.insert(config.name.clone(), config);
        }
        let registry_names = lock(&self.services.registry_configs);
        configs.extend(
            lock(&self.services.configs)
                .iter()
                .filter(|(name, _)| !registry_names.contains(*name))
                .map(|(name, config)| (name.clone(), config.clone())),
        );
        configs
    }

    // Only host-discovered configuration qualifies for the same trust decision
    // as startup. A runtime caller claiming the same scope/name is insufficient.
    fn configured_source(&self, config: &McpServerConfig) -> Option<&'static str> {
        if self.scope_parent.is_some() {
            return None;
        }
        if let Some(resolved) = self
            .resolver
            .resolve_all()
            .iter()
            .find(|c| c.name == config.name)
        {
            return (resolved == config).then(|| resolved.scope.as_str());
        }
        self.static_configs
            .contains(config)
            .then_some("APPLICATION_CONFIG")
    }

    /// Includes disabled services, which intentionally have no live connection.
    /// # Errors
    /// A failed preference restore is surfaced instead of showing every service as enabled.
    pub async fn list_services(&self) -> Result<Vec<McpServiceView>, ManagerError> {
        self.load_service_preferences().await?;
        Ok(self
            .service_configs()
            .into_values()
            .map(|config| {
                let enabled = self.is_service_enabled(&config.name);
                let connection = self.get_connection(&config.name);
                let connected = enabled
                    && connection
                        .as_ref()
                        .is_some_and(|c| c.status() == McpConnectionStatus::Connected);
                let tools: Vec<_> = connection
                    .as_ref()
                    .filter(|_| connected)
                    .into_iter()
                    .flat_map(|connection| self.published_tools(connection))
                    .map(|tool| {
                        let local = self.registry.as_ref().and_then(|registry| {
                            registry.find_enabled_by_tool_name(&config.name, &tool.name)
                        });
                        ServiceTool {
                            name: super::build_external_tool_name(
                                &config.name,
                                &tool.name,
                                local.as_ref(),
                            ),
                            description: local.and_then(|definition| {
                                definition.brief_description.or(definition.name)
                            }),
                        }
                    })
                    .collect();
                McpServiceView {
                    name: config.name.clone(),
                    transport: config.transport.as_str().to_owned(),
                    scope: config.scope.as_str().to_owned(),
                    enabled,
                    status: if enabled {
                        connection.as_ref().map_or_else(
                            || "disconnected".to_owned(),
                            |c| c.status().as_str().to_ascii_lowercase(),
                        )
                    } else {
                        "disabled".to_owned()
                    },
                    tool_count: tools.len(),
                    tools,
                }
            })
            .collect())
    }

    /// Persist intent before applying it. Disabling revokes the catalog and any
    /// pending connect; enabling never changes individual capability preferences.
    /// # Errors
    /// Unknown services or failed transactional persistence leave the previous preference intact.
    pub async fn set_service_enabled(
        self: &Arc<Self>,
        name: &str,
        enabled: bool,
    ) -> Result<McpServiceView, ManagerError> {
        self.load_service_preferences().await?;
        self.require_running()?;
        let config = self
            .service_configs()
            .remove(name)
            .ok_or_else(|| ManagerError::ServerNotFound(name.to_owned()))?;
        let removed = {
            let _change = self.services.mutation.lock().await;
            let mut next = lock(&self.services.preferences).clone();
            next.insert(name.to_owned(), enabled);
            if let Some(store) = &self.services.store {
                store
                    .save(next.clone())
                    .await
                    .map_err(|_| ManagerError::ServiceStorageUnavailable)?;
            }
            let mut directory = lock(&self.services.directory);
            *lock(&self.services.preferences) = next;
            if enabled {
                let mut tokens = lock(&self.services.cancellations);
                if tokens
                    .get(name)
                    .is_some_and(CancellationToken::is_cancelled)
                {
                    tokens.insert(name.to_owned(), CancellationToken::new());
                }
                None
            } else {
                if let Some(oauth) = &self.oauth {
                    oauth.cancel(name);
                }
                lock(&self.services.cancellations)
                    .entry(name.to_owned())
                    .or_default()
                    .cancel();
                let generation = self.next_generation(name);
                self.clear_tool_directory_locked(&mut directory, name);
                self.cancel_reconnect_work(name);
                self.get_connection(name).map(|connection| {
                    // A concurrent enable must start a new generation instead
                    // of mistaking this pending close for a live connection.
                    connection.set_status(McpConnectionStatus::Disabled);
                    (generation, connection)
                })
            }
        };
        if !enabled {
            if let Some((generation, connection)) = removed {
                if !connection
                    .close_if(|| self.owns_connection_cleanup(name, generation, &connection))
                    .await
                {
                    return Err(ManagerError::LifecycleChanged);
                }
                let _directory = lock(&self.services.directory);
                if self.generation_of(name) != generation {
                    return Err(ManagerError::LifecycleChanged);
                }
                if connection.cleanup_confirmed() {
                    super::remove_if_same(&self.connections, name, &connection);
                } else {
                    return Err(ManagerError::CleanupPending(name.to_owned()));
                }
            }
            if !self.is_service_enabled(name) {
                self.broadcast_health_status(name, McpConnectionStatus::Disabled);
            }
        } else if self
            .get_connection(name)
            .is_none_or(|c| c.status() != McpConnectionStatus::Connected)
        {
            self.activate_service(config).await?;
        }
        self.list_services()
            .await?
            .into_iter()
            .find(|s| s.name == name)
            .ok_or_else(|| ManagerError::ServerNotFound(name.to_owned()))
    }

    async fn activate_service(
        self: &Arc<Self>,
        config: McpServerConfig,
    ) -> Result<(), ManagerError> {
        let name = config.name.as_str();
        // Registry credentials must be resolved afresh. Explicit file/runtime
        // configuration continues to take priority over the registry.
        let source = self.configured_source(&config);
        let registry_definition = if source.is_none()
            && (lock(&self.services.registry_configs).contains(name)
                || !lock(&self.services.configs).contains_key(name))
        {
            self.registry.as_ref().and_then(|r| {
                r.list_all()
                    .into_iter()
                    .find(|d| d.extract_server_key() == name)
            })
        } else {
            None
        };
        if let Some(definition) = registry_definition {
            self.enable_from_registry(&definition).await?;
        } else {
            if let Some(source) = source {
                let _directory = lock(&self.services.directory);
                if !self.is_service_enabled(name) {
                    return Err(ManagerError::ServiceDisabled(name.to_owned()));
                }
                self.check_server_namespace_locked(name)?;
                if !self.approval.is_trusted(&config) {
                    self.approval.record_approval(&config, source);
                }
            }
            self.add_server(config).await?;
        }
        Ok(())
    }

    /// Rebuild a live service directory after a capability preference changes.
    pub fn refresh_service_tools(self: &Arc<Self>, name: &str) {
        let mut directory = lock(&self.services.directory);
        if let Some(connection) = self.get_connection(name)
            && self.is_service_enabled(name)
        {
            self.register_tools_locked(&mut directory, &connection);
        } else {
            self.clear_tool_directory_locked(&mut directory, name);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ApprovalPort, McpConfigScope, McpConfigurationResolver, McpToolSink, McpTransportType,
        ToolDefinition,
    };
    use serde_json::json;

    struct Fixture;

    impl ApprovalPort for Fixture {
        fn is_trusted(&self, _: &McpServerConfig) -> bool {
            true
        }
        fn record_approval(&self, _: &McpServerConfig, _: &str) {}
    }
    impl McpToolSink for Fixture {
        fn replace_server_tools(&self, _: &str, _: Vec<Arc<dyn zk_tools::Tool>>) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn service_directory_exposes_only_callable_names_and_no_transport_or_remote_payloads() {
        let config = McpServerConfig {
            name: "fixture".into(),
            transport: McpTransportType::Sdk,
            command: None,
            args: vec!["private-argument".into()],
            env: BTreeMap::new(),
            url: None,
            headers: BTreeMap::from([("test".into(), "private-header".into())]),
            scope: McpConfigScope::User,
        };
        let manager = McpClientManager::builder(Arc::new(Fixture), Arc::new(Fixture))
            .resolver(McpConfigurationResolver::new(None))
            .channel_permissions(BTreeMap::from([("fixture".into(), vec!["blocked".into()])]))
            .static_configs(vec![config.clone()])
            .build();
        manager.running.store(true, Ordering::Release);
        let conn = manager.add_server(config).await.unwrap();
        conn.set_status(McpConnectionStatus::Connected);
        conn.set_tools(
            ["lookup", "blocked"]
                .map(|name| ToolDefinition {
                    name: name.into(),
                    description: "private-description".into(),
                    input_schema: json!({"example":"private-default"}),
                })
                .to_vec(),
        );
        manager.register_tools_from_connection(&conn);
        let view = manager
            .list_services()
            .await
            .unwrap()
            .into_iter()
            .find(|s| s.name == "fixture")
            .unwrap();
        let output = serde_json::to_value(&view).unwrap();
        assert_eq!(view.tool_count, 1);
        assert_eq!(output["tools"], json!([{"name":"mcp__fixture__lookup"}]));
        assert!(!output.to_string().contains("private-"));
        let disabled = manager.set_service_enabled("fixture", false).await.unwrap();
        assert!(disabled.tools.is_empty());
        assert_eq!(disabled.tool_count, 0);
    }
}
