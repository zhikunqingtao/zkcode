//! A sorted, manifest-only catalog. Reload publishes a single snapshot and
//! leaves the previous one intact when a directory scan fails.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::RwLock;

use super::loader;
use super::{Plugin, PluginInfo};

/// Process-local declarative extension directory.
pub struct PluginManager {
    /// 插件名 → 已加载插件（旧 `loadedPlugins: ConcurrentHashMap`）。
    plugins: RwLock<BTreeMap<String, Plugin>>,
    /// 插件扫描基础目录（旧 `~/.zhikun`）。
    base_dir: PathBuf,
}

impl PluginManager {
    /// 创建管理器并指定基础目录。
    ///
    /// `base_dir` 默认是 `~/.zk`，加载器在其下
    /// 查找 `plugins/` 子目录。
    #[must_use]
    pub fn new(base_dir: PathBuf) -> Self {
        Self {
            plugins: RwLock::default(),
            base_dir,
        }
    }

    /// 从磁盘扫描并加载全部插件（旧 `initialize()`）。
    ///
    /// Startup is best-effort. No plugin code is executed.
    pub fn initialize(&self) {
        if let Err(error) = self.reload() {
            tracing::warn!(%error,"plugin catalog could not be loaded");
        }
    }

    /// 安装插件（旧 `installPlugin(path)`）。
    ///
    /// 从指定路径加载 manifest 并注册到管理器。同名插件会被覆盖（旧行为：
    /// `loadedPlugins.put(name, plugin)`）。
    ///
    /// # Errors
    /// manifest 解析失败或路径不存在时返回错误字符串。
    pub fn install(&self, path: &Path) -> Result<PluginInfo, String> {
        let plugin = loader::load_from_path(path)?;
        let info = plugin.to_info();
        tracing::info!(name = %plugin.name, "plugin installed");
        self.plugins
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(plugin.name.clone(), plugin);
        Ok(info)
    }

    /// 卸载插件（旧 `unloadPlugin(name)`）。
    ///
    /// 返回是否成功移除（旧 `loadedPlugins.remove(name) != null`）。
    pub fn uninstall(&self, name: &str) -> bool {
        let removed = self
            .plugins
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(name)
            .is_some();
        if removed {
            tracing::info!(name = %name, "plugin uninstalled");
        }
        removed
    }

    /// 全量重载（旧 `reloadPlugins()`）。
    ///
    /// # Errors
    /// Propagates directory I/O and ambiguous duplicate names.
    pub fn reload(&self) -> std::io::Result<usize> {
        let mut guard = self
            .plugins
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let next = loader::load_plugins(&self.base_dir)?;
        let count = next.len();
        *guard = next
            .into_iter()
            .map(|plugin| (plugin.name.clone(), plugin))
            .collect();
        Ok(count)
    }

    fn snapshot(&self) -> std::sync::RwLockReadGuard<'_, BTreeMap<String, Plugin>> {
        self.plugins
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Sorted for deterministic API responses.
    #[must_use]
    pub fn list(&self) -> Vec<PluginInfo> {
        self.snapshot().values().map(Plugin::to_info).collect()
    }

    /// 按名称获取插件信息。
    #[must_use]
    pub fn get(&self, name: &str) -> Option<PluginInfo> {
        self.snapshot().get(name).map(Plugin::to_info)
    }

    /// 已加载插件数量。
    #[must_use]
    pub fn count(&self) -> usize {
        self.snapshot().len()
    }

    /// 是否已加载指定插件。
    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        self.snapshot().contains_key(name)
    }
}

impl Default for PluginManager {
    fn default() -> Self {
        Self::new(zk_core::paths::user_config_dir())
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;

    use super::PluginManager;

    /// 在 OS temp 目录下创建唯一子目录（用 test name 区分避免并行冲突）。
    fn tmp_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir()
            .join("zk-plugin-tests")
            .join(format!("{label}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create tmp dir");
        dir.canonicalize().unwrap()
    }

    fn setup_plugin_dir(base: &std::path::Path, name: &str, toml: &str) {
        let plugin_dir = base.join("plugins").join(name);
        fs::create_dir_all(&plugin_dir).expect("create dir");
        fs::write(plugin_dir.join("manifest.toml"), toml).expect("write manifest");
    }

    #[test]
    fn new_manager_is_empty() {
        let pm = PluginManager::default();
        assert_eq!(pm.count(), 0);
        assert!(pm.list().is_empty());
    }

    #[test]
    fn initialize_loads_plugins_from_disk() {
        let tmp = tmp_dir("init");
        setup_plugin_dir(
            &tmp,
            "hello",
            "name = \"hello\"\nversion = \"1.0.0\"\ndescription = \"Hi\"",
        );
        setup_plugin_dir(&tmp, "world", "name = \"world\"\nversion = \"2.0.0\"");

        let pm = PluginManager::new(tmp);
        pm.initialize();
        assert_eq!(pm.count(), 2);
        assert!(pm.contains("hello"));
        assert!(pm.contains("world"));
    }

    #[test]
    fn install_and_uninstall() {
        let tmp = tmp_dir("install");
        let plugin_dir = tmp.join("my-plugin");
        fs::create_dir_all(&plugin_dir).expect("create dir");
        fs::write(
            plugin_dir.join("manifest.toml"),
            "name = \"my-plugin\"\nversion = \"0.1.0\"",
        )
        .expect("write manifest");

        let pm = PluginManager::default();
        let info = pm.install(&plugin_dir).expect("install");
        assert_eq!(info.name, "my-plugin");
        assert_eq!(pm.count(), 1);

        assert!(pm.uninstall("my-plugin"));
        assert_eq!(pm.count(), 0);
        assert!(!pm.uninstall("my-plugin"), "double uninstall");
    }

    #[test]
    fn reload_clears_and_rescans() {
        let tmp = tmp_dir("reload");
        setup_plugin_dir(&tmp, "alpha", "name = \"alpha\"\nversion = \"1.0.0\"");

        let pm = PluginManager::new(tmp.clone());
        pm.initialize();
        assert_eq!(pm.count(), 1);

        setup_plugin_dir(&tmp, "beta", "name = \"beta\"\nversion = \"1.0.0\"");
        pm.reload().unwrap();
        assert_eq!(pm.count(), 2);
    }

    #[test]
    fn bad_manifests_are_skipped_and_ambiguous_reload_preserves_previous_catalog() {
        let root = tmp_dir("isolation");
        setup_plugin_dir(&root, "good", r#"name="good""#);
        setup_plugin_dir(&root, "bad", r#"name="../bad""#);
        setup_plugin_dir(&root, "big", &format!("name='big'\n#{}", "x".repeat(65536)));
        let linked = root.join("plugins/linked");
        fs::create_dir(&linked).unwrap();
        std::os::unix::fs::symlink(
            root.join("plugins/good/manifest.toml"),
            linked.join("manifest.toml"),
        )
        .unwrap();
        let pm = PluginManager::new(root.clone());
        assert_eq!(pm.reload().unwrap(), 1);
        assert!(pm.install(&linked).is_err());
        setup_plugin_dir(&root, "another", r#"name="good""#);
        assert!(pm.reload().is_err());
        assert!(pm.contains("good"));
        assert_eq!(pm.count(), 1);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn list_returns_sorted_infos() {
        let tmp = tmp_dir("sorted");
        setup_plugin_dir(&tmp, "zebra", "name = \"zebra\"");
        setup_plugin_dir(&tmp, "alpha", "name = \"alpha\"");

        let pm = PluginManager::new(tmp);
        pm.initialize();
        let list = pm.list();
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].name, "alpha");
        assert_eq!(list[1].name, "zebra");
    }

    #[test]
    fn install_missing_path_returns_error() {
        let pm = PluginManager::default();
        let err = pm
            .install(std::path::Path::new("/nonexistent/dir"))
            .unwrap_err();
        assert!(err.contains("manifest"), "unexpected: {err}");
    }
}
