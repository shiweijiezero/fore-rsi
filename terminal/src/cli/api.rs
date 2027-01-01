use std::io::{BufRead, BufReader, Read, Write};

use crate::api::types::{EmptyParams, Method, Request};

pub(super) fn run_api_command(args: &[String]) -> std::io::Result<i32> {
    let Some(subcommand) = args.first().map(String::as_str) else {
        print_api_help();
        return Ok(2);
    };

    match subcommand {
        "snapshot" => api_snapshot(&args[1..]),
        "call" => api_call(&args[1..]),
        "subscribe" => api_subscribe(&args[1..]),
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
        eprintln!("usage: herdr api call");
        return Ok(2);
    }
    let mut payload = String::new();
    std::io::stdin().read_to_string(&mut payload)?;
    let request: Request = serde_json::from_str(payload.trim()).map_err(|err| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("invalid JSON-RPC request on stdin: {err}"),
        )
    })?;
    super::print_response(&super::send_request(&request)?)
}

fn api_subscribe(args: &[String]) -> std::io::Result<i32> {
    if !args.is_empty() {
        eprintln!("usage: herdr api subscribe");
        return Ok(2);
    }
    let mut payload = String::new();
    std::io::stdin().read_to_string(&mut payload)?;
    let request: Request = serde_json::from_str(payload.trim()).map_err(|err| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("invalid JSON-RPC subscribe request on stdin: {err}"),
        )
    })?;
    let mut stream = crate::ipc::connect_local_stream(&crate::api::socket_path())?;
    let mut encoded = serde_json::to_string(&request).map_err(std::io::Error::other)?;
    encoded.push('\n');
    stream.write_all(encoded.as_bytes())?;
    stream.flush()?;

    let mut reader = BufReader::new(stream);
    let mut stdout = std::io::stdout();
    let mut line = String::new();
    loop {
        line.clear();
        let bytes = reader.read_line(&mut line)?;
        if bytes == 0 {
            return Ok(0);
        }
        if stdout.write_all(line.as_bytes()).is_err() || stdout.flush().is_err() {
            return Ok(0);
        }
    }
}

fn print_api_help() {
    eprintln!("herdr api commands:");
    eprintln!("  herdr api snapshot");
    eprintln!("  herdr api call");
    eprintln!("  herdr api subscribe");
}
