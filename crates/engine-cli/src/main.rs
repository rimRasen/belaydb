//! Operator CLI for the engine. Commands arrive in milestone M6.

fn main() {
    println!(
        "{} {} (pre-release; commands arrive in milestone M6)",
        env!("CARGO_PKG_NAME"),
        env!("CARGO_PKG_VERSION")
    );
}
