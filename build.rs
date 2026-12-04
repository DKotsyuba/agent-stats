//! Exposes the target this binary is built for; `self-install` accepts only bundles for it.
fn main() {
    let target = match std::env::var("TARGET") {
        Ok(target) => target,
        Err(error) => {
            eprintln!("cargo did not set TARGET: {error}");
            std::process::exit(1);
        }
    };
    println!("cargo::rustc-env=TARGET={target}");
}
