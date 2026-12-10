//! Service admission settings, private state and credential validation.
use super::{Error, normalize};
use agent_mcp_fs::{DirectoryAction, DirectoryPolicy};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs::{self, DirBuilder, File, OpenOptions},
    net::SocketAddr,
    os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

pub(super) const SOCKET: &str = "/run/agent-stats/read.sock";

/// Fixed upper bounds keep the configured request and queue maxima composable.
#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Config {
    pub listen: SocketAddr,
    pub state_dir: PathBuf,
    pub socket: PathBuf,
    pub allowed_uids: Vec<u32>,
    /// Exact UIDs that may write result ratings. When absent, anyone who may read may rate.
    pub rating_uids: Option<Vec<u32>>,
    /// Exact UIDs that may push task records with `record_task`; empty disables the op.
    pub task_writer_uids: Vec<u32>,
    /// Optional owner-maintained API list prices for read-time task cost.
    pub prices_file: PathBuf,
    /// Agent Quota socket polled for `pace_snapshot`; quota calibration is off when absent.
    pub quota_socket: Option<PathBuf>,
    /// Kernel UID the Agent Quota server must have; defaults to the service's own UID.
    pub quota_server_uid: Option<u32>,
    pub token_file: PathBuf,
    pub digest_key_file: PathBuf,
    pub provider_labels: BTreeMap<String, String>,
    /// Model-name prefix → provider label for custom gateways that report no base URL
    /// (e.g. `"glm-" = "zai"`); the longest matching prefix wins.
    pub model_providers: BTreeMap<String, String>,
    pub max_body_bytes: usize,
    pub max_records: usize,
    pub max_requests: usize,
    pub write_backlog: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([127, 0, 0, 1], 4318)),
            state_dir: "/var/lib/agent-stats".into(),
            socket: SOCKET.into(),
            allowed_uids: Vec::new(),
            rating_uids: None,
            task_writer_uids: Vec::new(),
            prices_file: "/etc/agent-stats/prices.toml".into(),
            quota_socket: None,
            quota_server_uid: None,
            token_file: "/etc/agent-stats/ingest.token".into(),
            digest_key_file: "/etc/agent-stats/digest.key".into(),
            provider_labels: BTreeMap::new(),
            model_providers: BTreeMap::new(),
            max_body_bytes: 512 * 1024,
            max_records: 512,
            max_requests: 8,
            write_backlog: 8,
        }
    }
}

impl Config {
    /// Refuse invalid limits and non-loopback listeners without echoing configuration values.
    pub(super) fn load(path: &Path) -> Result<Self, Error> {
        let input = read(
            File::open(path).map_err(|_| Error("config_open_failed"))?,
            64 * 1024,
        )
        .map_err(|_| Error("config_read_failed"))?;
        let input = std::str::from_utf8(&input).map_err(|_| Error("invalid_config"))?;
        let config: Self = toml::from_str(input).map_err(|_| Error("invalid_config"))?;
        if !config.listen.ip().is_loopback()
            || ![
                &config.state_dir,
                &config.socket,
                &config.token_file,
                &config.digest_key_file,
                &config.prices_file,
            ]
            .into_iter()
            .chain(&config.quota_socket)
            .all(|path| path.is_absolute())
            || !(1..=1024 * 1024).contains(&config.max_body_bytes)
            || !(1..=1024).contains(&config.max_records)
            || !(1..=16).contains(&config.max_requests)
            || !(1..=32).contains(&config.write_backlog)
            || config
                .provider_labels
                .values()
                .chain(config.model_providers.values())
                .any(|value| !normalize::label(value))
            || config
                .model_providers
                .keys()
                .any(|prefix| !normalize::label(prefix))
        {
            return Err(Error("invalid_config"));
        }
        Ok(config)
    }
}

/// Read only a service-owned regular credential file with exactly 0600 permissions.
pub(super) fn secret(path: &Path) -> Result<Vec<u8>, Error> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(path)
        .map_err(|_| Error("credential_open_failed"))?;
    let metadata = file
        .metadata()
        .map_err(|_| Error("credential_open_failed"))?;
    if !metadata.is_file()
        || metadata.mode() & 0o7777 != 0o600
        || metadata.uid() != agent_mcp_fs::effective_uid()
    {
        return Err(Error("unsafe_credential"));
    }
    let mut value = read(file, 129).map_err(|_| Error("invalid_credential"))?;
    if value.last() == Some(&b'\n') {
        value.pop();
    }
    if !(32..=128).contains(&value.len()) || !value.iter().all(u8::is_ascii_graphic) {
        return Err(Error("invalid_credential"));
    }
    Ok(value)
}

/// Read a bounded local file and reject a truncated input.
fn read(file: File, limit: usize) -> std::io::Result<Vec<u8>> {
    agent_mcp_fs::read_bounded(file, limit as u64)
}

/// Create the private SQLite directory or verify an existing one. Kept local rather than the
/// shared exact-mode policy, which also refuses the special setgid/setuid/sticky bits that
/// this check ignores on an existing directory.
pub(super) fn private_dir(path: &Path) -> Result<(), Error> {
    match DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => (),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => (),
        Err(_) => return Err(Error("state_directory_failed")),
    }
    let metadata = fs::symlink_metadata(path).map_err(|_| Error("unsafe_directory"))?;
    if !metadata.is_dir()
        || metadata.uid() != agent_mcp_fs::effective_uid()
        || metadata.mode() & 0o777 != 0o700
    {
        return Err(Error("unsafe_directory"));
    }
    Ok(())
}

/// Require a service-owned socket parent. Group traversal and read bits are permitted;
/// group and other write bits are refused.
pub(super) fn socket_directory(path: &Path) -> Result<(), Error> {
    agent_mcp_fs::private_dir(
        path,
        DirectoryPolicy::RejectGroupOtherWrite,
        DirectoryAction::Existing,
    )
    .map(|_| ())
    .map_err(|_| Error("unsafe_directory"))
}

/// Return whether the socket path is vacant or has a service-owned stale candidate.
pub(super) fn existing_socket(path: &Path) -> Result<bool, Error> {
    match fs::symlink_metadata(path) {
        Ok(metadata)
            if metadata.file_type().is_socket()
                && metadata.uid() == agent_mcp_fs::effective_uid() =>
        {
            Ok(true)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        _ => Err(Error("unsafe_socket")),
    }
}

/// Hold an advisory lock for a service-owned endpoint or database for its lifetime.
pub(super) fn lock(path: &Path) -> Result<File, Error> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(path)
        .map_err(|_| Error("lock_open_failed"))?;
    if !file.metadata().is_ok_and(|metadata| {
        metadata.is_file()
            && metadata.uid() == agent_mcp_fs::effective_uid()
            && metadata.mode() & 0o777 == 0o600
    }) {
        return Err(Error("unsafe_lock"));
    }
    fs2::FileExt::try_lock_exclusive(&file).map_err(|_| Error("already_running"))?;
    Ok(file)
}

#[cfg(test)]
#[allow(
    clippy::expect_used,
    reason = "Test setup failures should include their cause"
)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    /// The shipped example parses, also with its optional task and quota settings enabled.
    #[test]
    fn example_config_parses() {
        let example = include_str!("../../examples/agent-stats.toml");
        let config: Config = toml::from_str(example).expect("example");
        assert!(config.task_writer_uids.is_empty() && config.quota_socket.is_none());
        let enabled = example
            .replace("# prices_file", "prices_file")
            .replace("# quota_socket", "quota_socket")
            .replace("# quota_server_uid", "quota_server_uid");
        let config: Config = toml::from_str(&enabled).expect("enabled example");
        assert_eq!(config.quota_server_uid, Some(999));
        assert_eq!(
            config.prices_file,
            Path::new("/etc/agent-stats/prices.toml")
        );
    }

    /// The state directory is created 0700, refuses other permission bits, and keeps
    /// accepting special bits (a setgid parent lends them to new directories too).
    #[test]
    fn state_directory_policy_is_unchanged() {
        let base = tempfile::tempdir().expect("tempdir");
        let fresh = base.path().join("fresh");
        private_dir(&fresh).expect("created");
        assert_eq!(fs::metadata(&fresh).expect("mode").mode() & 0o777, 0o700);
        let open = base.path().join("open");
        fs::create_dir(&open).expect("open dir");
        fs::set_permissions(&open, fs::Permissions::from_mode(0o755)).expect("mode");
        assert_eq!(
            private_dir(&open).expect_err("mode 0755").code(),
            "unsafe_directory"
        );
        let setgid = base.path().join("setgid");
        fs::create_dir(&setgid).expect("setgid dir");
        fs::set_permissions(&setgid, fs::Permissions::from_mode(0o2700)).expect("mode");
        private_dir(&setgid).expect("special bits stay accepted");
    }

    /// The socket parent refuses group/other write bits and permits shared traversal.
    #[test]
    fn socket_directory_policy_is_unchanged() {
        let base = tempfile::tempdir().expect("tempdir");
        // The shared policy refuses symlinked ancestors (macOS TMPDIR lives under /var -> /private/var).
        let root = base.path().canonicalize().expect("canonical tempdir");
        let shared = root.join("shared");
        fs::create_dir(&shared).expect("shared dir");
        fs::set_permissions(&shared, fs::Permissions::from_mode(0o755)).expect("mode");
        socket_directory(&shared).expect("shared traversal");
        fs::set_permissions(&shared, fs::Permissions::from_mode(0o775)).expect("mode");
        assert_eq!(
            socket_directory(&shared).expect_err("group write").code(),
            "unsafe_directory"
        );
        assert_eq!(
            socket_directory(&root.join("absent"))
                .expect_err("absent")
                .code(),
            "unsafe_directory"
        );
    }
}
