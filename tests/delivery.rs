//! Consumer-owned delivery integration tests over the shared `agent-mcp-delivery`.
#![cfg(unix)]
#![allow(
    clippy::unwrap_used,
    reason = "Test setup failures should panic with their cause"
)]
use agent_mcp_delivery::{InstallOptions, Manifest, digest, install, package, use_version, verify};
use std::{
    fs,
    path::{Path, PathBuf},
};

/// Highest on-disk state schema supported by this product (family profile `state = "local"`).
const CURRENT_STATE_SCHEMA: u32 = 1;
const PRODUCT: &str = "agent-test";
const TARGET: &str = "aarch64-apple-darwin";

fn options() -> InstallOptions<'static> {
    InstallOptions {
        product: PRODUCT,
        target: TARGET,
        current_state_schema: CURRENT_STATE_SCHEMA,
        respect_executable_umask: false,
        recreate_missing_lock: false,
    }
}
fn fixture(root: &Path, version: &str, state_schema: u32) -> PathBuf {
    let binary = root.join(format!("source-{version}"));
    fs::write(&binary, b"fixture, not executable").unwrap();
    let bundle = root.join(format!("bundle-{version}"));
    package(
        &binary,
        &bundle,
        Manifest {
            schema_version: 1,
            profile: "single-binary-v1".into(),
            product: PRODUCT.into(),
            version: version.into(),
            source_commit: "a".repeat(40),
            target: TARGET.into(),
            binary: format!("{PRODUCT}-{TARGET}"),
            size: 1,
            sha256: "0".repeat(64),
            state_schema,
            run_id: None,
            run_attempt: None,
        },
        CURRENT_STATE_SCHEMA,
    )
    .unwrap();
    bundle
}
fn current(home: &Path) -> PathBuf {
    fs::read_link(home.join("standalone/current")).unwrap()
}
#[test]
fn verified_bundle() {
    let t = tempfile::tempdir().unwrap();
    assert_eq!(
        verify(&fixture(t.path(), "0.1.0", 0), CURRENT_STATE_SCHEMA)
            .unwrap()
            .version,
        "0.1.0"
    );
}
#[test]
fn tampered_binary_rejected() {
    let t = tempfile::tempdir().unwrap();
    let b = fixture(t.path(), "0.1.0", 0);
    fs::write(b.join("agent-test-aarch64-apple-darwin"), b"tampered").unwrap();
    assert!(verify(&b, CURRENT_STATE_SCHEMA).is_err());
}
#[test]
fn extra_file_rejected() {
    let t = tempfile::tempdir().unwrap();
    let b = fixture(t.path(), "0.1.0", 0);
    fs::write(b.join("extra"), b"x").unwrap();
    assert!(verify(&b, CURRENT_STATE_SCHEMA).is_err());
}
#[test]
fn binary_symlink_rejected() {
    let t = tempfile::tempdir().unwrap();
    let b = fixture(t.path(), "0.1.0", 0);
    let p = b.join("agent-test-aarch64-apple-darwin");
    fs::remove_file(&p).unwrap();
    std::os::unix::fs::symlink(t.path().join("source-0.1.0"), p).unwrap();
    assert!(verify(&b, CURRENT_STATE_SCHEMA).is_err());
}
#[test]
fn digest_bounds_and_hash() {
    let t = tempfile::tempdir().unwrap();
    let p = fixture(t.path(), "0.1.0", 0).join(format!("{PRODUCT}-{TARGET}"));
    let (size, sha) = digest(&p).unwrap();
    assert_eq!(size, b"fixture, not executable".len() as u64);
    assert_eq!(sha.len(), 64);
    assert!(
        sha.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    );
}
#[test]
fn install_noop_and_rollback() {
    let t = tempfile::tempdir().unwrap();
    let h = t.path().join("home");
    let bin = t.path().join("bin");
    fs::create_dir(&bin).unwrap();
    let a = fixture(t.path(), "0.1.0", 0);
    let b = fixture(t.path(), "0.2.0", 0);
    install(&a, &h, &bin, options()).unwrap();
    install(&a, &h, &bin, options()).unwrap();
    install(&b, &h, &bin, options()).unwrap();
    use_version(&h, &bin, "0.1.0", options()).unwrap();
    assert_eq!(current(&h), PathBuf::from("releases/0.1.0"));
}
#[test]
fn stateful_upgrade_and_rollback_keep_owner_state_intact() {
    let t = tempfile::tempdir().unwrap();
    let h = t.path().join("home");
    // The owner's pre-existing local state, outside `standalone/`. A home that
    // already exists must be exactly 0700; clear a setgid bit inherited from the parent.
    {
        use std::os::unix::fs::PermissionsExt;
        fs::create_dir_all(h.join("state/v1")).unwrap();
        for dir in ["", "state", "state/v1"] {
            fs::set_permissions(h.join(dir), fs::Permissions::from_mode(0o700)).unwrap();
        }
    }
    fs::write(h.join("config.toml"), b"[storage]\nroot = \"/tmp/wt\"\n").unwrap();
    fs::write(h.join("state/v1/registry.json"), b"{\"entries\":[]}\n").unwrap();
    let (config, registry) = (
        fs::read(h.join("config.toml")).unwrap(),
        fs::read(h.join("state/v1/registry.json")).unwrap(),
    );
    let bin = t.path().join("bin");
    fs::create_dir(&bin).unwrap();
    install(
        &fixture(t.path(), "0.1.0", CURRENT_STATE_SCHEMA),
        &h,
        &bin,
        options(),
    )
    .unwrap();
    install(
        &fixture(t.path(), "0.2.0", CURRENT_STATE_SCHEMA),
        &h,
        &bin,
        options(),
    )
    .unwrap();
    use_version(&h, &bin, "0.1.0", options()).unwrap();
    assert_eq!(current(&h), PathBuf::from("releases/0.1.0"));
    assert_eq!(fs::read(h.join("config.toml")).unwrap(), config);
    assert_eq!(
        fs::read(h.join("state/v1/registry.json")).unwrap(),
        registry
    );
}
#[test]
fn older_state_schema_cannot_run_over_newer_state() {
    let t = tempfile::tempdir().unwrap();
    let h = t.path().join("home");
    let bin = t.path().join("bin");
    fs::create_dir(&bin).unwrap();
    install(
        &fixture(t.path(), "0.1.0", CURRENT_STATE_SCHEMA),
        &h,
        &bin,
        options(),
    )
    .unwrap();
    assert!(install(&fixture(t.path(), "0.2.0", 0), &h, &bin, options()).is_err());
    assert!(use_version(&h, &bin, "0.2.0", options()).is_err());
    assert_eq!(current(&h), PathBuf::from("releases/0.1.0"));
}
#[test]
fn unmanaged_launcher_preserved() {
    let t = tempfile::tempdir().unwrap();
    let b = fixture(t.path(), "0.1.0", 0);
    let bin = t.path().join("bin");
    fs::create_dir(&bin).unwrap();
    fs::write(bin.join(PRODUCT), b"mine").unwrap();
    assert!(install(&b, &t.path().join("home"), &bin, options()).is_err());
    assert_eq!(fs::read(bin.join(PRODUCT)).unwrap(), b"mine");
}
#[test]
fn foreign_product_or_target_rejected() {
    let t = tempfile::tempdir().unwrap();
    let h = t.path().join("home");
    let bin = t.path().join("bin");
    fs::create_dir(&bin).unwrap();
    install(
        &fixture(t.path(), "0.1.0", CURRENT_STATE_SCHEMA),
        &h,
        &bin,
        options(),
    )
    .unwrap();
    for (version, product, target) in [
        ("0.2.0", "agent-other", TARGET),
        ("0.3.0", PRODUCT, "x86_64-unknown-linux-gnu"),
    ] {
        let mut other = options();
        other.product = product;
        other.target = target;
        assert!(
            install(
                &fixture(t.path(), version, CURRENT_STATE_SCHEMA),
                &h,
                &bin,
                other
            )
            .is_err()
        );
        assert!(use_version(&h, &bin, "0.1.0", other).is_err());
        assert!(!h.join("standalone/releases").join(version).exists());
    }
    assert_eq!(current(&h), PathBuf::from("releases/0.1.0"));
}
#[test]
fn missing_lock_is_not_recreated_by_default() {
    let t = tempfile::tempdir().unwrap();
    let h = t.path().join("home");
    let bin = t.path().join("bin");
    fs::create_dir(&bin).unwrap();
    install(
        &fixture(t.path(), "0.1.0", CURRENT_STATE_SCHEMA),
        &h,
        &bin,
        options(),
    )
    .unwrap();
    let b = fixture(t.path(), "0.2.0", CURRENT_STATE_SCHEMA);
    fs::remove_file(h.join("standalone/install.lock")).unwrap();
    assert!(install(&b, &h, &bin, options()).is_err());
    assert!(!h.join("standalone/install.lock").exists());
    assert_eq!(current(&h), PathBuf::from("releases/0.1.0"));
    let mut recovery = options();
    recovery.recreate_missing_lock = true;
    install(&b, &h, &bin, recovery).unwrap();
    assert_eq!(current(&h), PathBuf::from("releases/0.2.0"));
}

/// Exercise the published bootstrap with a synthetic Linux release and no network.
#[cfg(target_os = "linux")]
#[test]
fn linux_bootstrap_verifies_downloads_before_execution() {
    let dir = tempfile::tempdir().unwrap();
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("install.sh");
    let result = std::process::Command::new("/bin/bash")
        .current_dir(dir.path())
        .env_clear()
        .env("HOME", dir.path())
        .env("TMPDIR", dir.path())
        .env("PATH", "/usr/bin:/bin")
        .arg("-c")
        .arg(
            r#"
set -eu
mkdir assets
asset=agent-stats-x86_64-unknown-linux-gnu
printf '#!/bin/sh\ntest "$1" = self-install && touch "$HOME/ran"\n' > "assets/$asset"
echo '{}' > assets/release-manifest.json
(cd assets && sha256sum "$asset" release-manifest.json > SHA256SUMS)
gh() { return 1; }
curl() { cp "$HOME/assets/${16##*/}" "${18}"; }
export -f gh curl
bash "$1" --version 0.5.3
test -f ran
rm ran
echo changed >> "assets/$asset"
if bash "$1" --version 0.5.3; then exit 1; fi
test ! -e ran
"#,
        )
        .arg("bootstrap-test")
        .arg(script)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}
