use std::io::Read;

use crate::api::types::{EmptyParams, Method, Request};

pub(super) fn run_api_command(args: &[String]) -> std::io::Result<i32> {
    let Some(subcommand) = args.first().map(String::as_str) else {
        print_api_help();
        return Ok(2);
    };

    match subcommand {
        "snapshot" => api_snapshot(&args[1..]),
        "call" => api_call(&args[1..]),
        "help" | "--help" | "-h" => {
            print_api_help();
            Ok(0)
        }
        _ => {
            print_api_help();
            Ok(2)
        }
    }
}

fn api_snapshot(args: &[String]) -> std::io::Result<i32> {
    if !args.is_empty() {
        eprintln!("usage: herdr api snapshot");
        return Ok(2);
    }

    super::print_response(&super::send_request(&Request {
        id: "cli:api:snapshot".into(),
        method: Method::SessionSnapshot(EmptyParams::default()),
    })?)
}

fn api_call(args: &[String]) -> std::io::Result<i32> {
    if !args.is_empty() {
        eprintln!("usage: herdr api call  (reads one JSON-RPC Request from stdin)");
        return Ok(2);
    }
    let mut raw = String::new();
    std::io::stdin().lock().read_to_string(&mut raw)?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        eprintln!("herdr api call: expected JSON-RPC request on stdin");
        return Ok(2);
    }
    let request: Request = match serde_json::from_str(trimmed) {
        Ok(request) => request,
        Err(error) => {
            eprintln!("herdr api call: invalid JSON-RPC request: {error}");
            return Ok(2);
        }
    };
    super::print_response(&super::send_request(&request)?)
}

fn print_api_help() {
    eprintln!("herdr api commands:");
    eprintln!("  herdr api snapshot");
    eprintln!("  herdr api call");
}
