use std::io;
use std::process::ExitCode;

use rs_arrow_ipc_ints2stats::IntsStat;
use rs_arrow_ipc_ints2stats::stdin2ipc2ibat2stats2sink;

fn io_colix() -> impl FnOnce() -> Result<usize, io::Error> {
    || Ok(0)
}

fn io_main() -> impl FnOnce() -> Result<(), io::Error> {
    || {
        let colix: usize = io_colix()().unwrap_or_default();
        stdin2ipc2ibat2stats2sink(colix, |ist: &IntsStat| {
            println!("{ist}");
            Ok(())
        })
    }
}

fn sub() -> Result<(), io::Error> {
    io_main()()
}

fn main() -> ExitCode {
    sub().map(|_| ExitCode::SUCCESS).unwrap_or_else(|e| {
        eprintln!("{e}");
        ExitCode::FAILURE
    })
}
