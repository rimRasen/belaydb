//! The `belaydb` command. All of it is in the library, so that the Python
//! package can offer the same command.

use std::process::ExitCode;

fn main() -> ExitCode {
    ExitCode::from(belaydb_cli::main(std::env::args_os()))
}
