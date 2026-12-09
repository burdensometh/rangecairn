use std::fs;
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::engine::{Database, FaultPoint, Observer, Options};
use crate::{invalid, Error, Result};

use super::client;
use super::protocol::number;
use super::server::{self, ServerOptions};
use super::tuning;

const USAGE: &str = "rangecairn serve DIR [--addr IP:PORT] [--block-bytes N] [--merge-keys N]\n\
    [--active-bytes N] [--merge-bytes N] [--pending-generations N] [--pending-bytes N]\n\
    [--retry-after-ms N] [--clients N] [--snapshots N]\n\
    [--maintain default|BYTES,L0,L1[,collect|keep]] [--crash POINT | --gate POINT]\n\
rangecairn request IP:PORT COMMAND [ARG ...]\n\
rangecairn stream IP:PORT\n\
rangecairn check DIR\n\
rangecairn fault-points";

const CRASH_EXIT: i32 = 93;

pub fn command_line() -> ExitCode {
    let mut args = std::env::args().skip(1);
    match run(&mut args) {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            eprintln!("{}: {error}", error.kind());
            ExitCode::from(1)
        }
    }
}

fn run(args: &mut impl Iterator<Item = String>) -> Result<u8> {
    let command = args.next();
    match command.as_deref() {
        Some("serve") => {
            let root = PathBuf::from(required(args, "database directory")?);
            let options = ServeArguments::parse(args)?;
            let observer = options.control.observer(&root)?;
            let database = Database::with_observer(&root, options.db, observer)?;
            server::serve(database, options.server)?;
            Ok(0)
        }
        Some("request") => {
            let address = parse_address(&required(args, "address")?)?;
            let parts: Vec<_> = args.collect();
            if parts.is_empty() {
                return Err(invalid("missing request"));
            }
            if parts.iter().any(|word| word.bytes().any(|byte| byte.is_ascii_control())) {
                return Err(invalid("request arguments must not contain control bytes"));
            }
            let line = parts.join(" ");
            if line.len() >= super::protocol::MAX_REQUEST {
                return Err(invalid("request exceeds wire limit"));
            }
            client::single(address, &line)
        }
        Some("stream") => {
            let address = parse_address(&required(args, "address")?)?;
            ensure_end(args)?;
            client::stream(address)
        }
        Some("check") => {
            let path = PathBuf::from(required(args, "database directory")?);
            ensure_end(args)?;
            let db = Database::open(path, Options::default())?;
            let result = db.verify()?;
            println!(
                "OK check epoch={} tables={} points={} ranges={} bytes={}",
                result.epoch, result.files, result.points, result.intervals, result.bytes
            );
            Ok(0)
        }
        Some("fault-points") => {
            ensure_end(args)?;
            for point in FaultPoint::ALL {
                println!("{point}");
            }
            Ok(0)
        }
        None | Some("-h" | "--help") => {
            println!("{USAGE}");
            Ok(0)
        }
        Some(name) => Err(invalid(format!("unknown subcommand {name}\n{USAGE}"))),
    }
}

struct ServeArguments {
    db: Options,
    server: ServerOptions,
    control: Control,
}

impl ServeArguments {
    fn parse(args: &mut impl Iterator<Item = String>) -> Result<Self> {
        let mut db = Options::default();
        let mut server = ServerOptions {
            address: "127.0.0.1:0".parse().unwrap(),
            clients: 32,
            snapshots: 128,
            maintenance: None,
        };
        let mut control = Control::None;
        while let Some(flag) = args.next() {
            let value = required(args, &flag)?;
            match flag.as_str() {
                "--addr" => server.address = parse_address(&value)?,
                "--clients" => server.clients = number(&value, "client limit")?,
                "--snapshots" => server.snapshots = number(&value, "snapshot limit")?,
                "--maintain" => server.maintenance = Some(tuning::parse_policy(&value)?),
                "--block-bytes" => db.block_bytes = number(&value, "block size")?,
                "--merge-keys" => db.merge_keys = number(&value, "merge key target")?,
                "--active-bytes" => db.max_active_bytes = number(&value, "active byte limit")?,
                "--merge-bytes" => db.max_merge_bytes = number(&value, "merge byte limit")?,
                "--pending-generations" | "--max-pending-generations" | "--flush-queue" => {
                    db.max_pending_generations = number(&value, "pending generation limit")?
                }
                "--pending-bytes" | "--max-pending-bytes" | "--backlog-bytes" => {
                    db.max_pending_bytes = number(&value, "pending byte limit")?
                }
                "--retry-after-ms" | "--retry-after" => {
                    db.retry_after_ms = number(&value, "retry-after hint")?
                }
                "--crash" | "--gate" => {
                    if !matches!(control, Control::None) {
                        return Err(invalid("specify one crash or gate point"));
                    }
                    let point = value.parse()?;
                    control = if flag == "--crash" { Control::Crash(point) } else { Control::Gate(point) };
                }
                _ => return Err(invalid(format!("unknown serve option {flag}"))),
            }
        }
        if !server.address.ip().is_loopback() {
            return Err(invalid("the storage service only binds loopback"));
        }
        if let Some(policy) = &server.maintenance {
            if policy.flush_bytes > db.max_active_bytes {
                return Err(invalid("maintenance threshold exceeds active byte limit"));
            }
        }
        Ok(Self { db, server, control })
    }
}

fn parse_address(value: &str) -> Result<SocketAddr> {
    value.parse().map_err(|_| invalid("address must be a numeric IP and port"))
}

fn required(args: &mut impl Iterator<Item = String>, label: &str) -> Result<String> {
    args.next().ok_or_else(|| invalid(format!("missing {label}")))
}

fn ensure_end(args: &mut impl Iterator<Item = String>) -> Result<()> {
    if args.next().is_some() {
        return Err(invalid("unexpected positional argument"));
    }
    Ok(())
}

enum Control {
    None,
    Crash(FaultPoint),
    Gate(FaultPoint),
}

impl Control {
    fn observer(self, root: &Path) -> Result<Observer> {
        match self {
            Self::None => Ok(Observer::default()),
            Self::Crash(target) => Ok(Observer::new(move |point| {
                if point == target {
                    eprintln!("FAULT {point} exit={CRASH_EXIT}");
                    std::process::exit(CRASH_EXIT);
                }
                Ok(())
            })),
            Self::Gate(target) => {
                let arrived = root.join(format!("gate.{target}.arrived"));
                let release = root.join(format!("gate.{target}.release"));
                if arrived.exists() || release.exists() {
                    return Err(invalid("gate markers already exist; use a fresh gate directory or remove those markers"));
                }
                let fired = AtomicBool::new(false);
                Ok(Observer::new(move |point| {
                    if point == target && !fired.swap(true, Ordering::AcqRel) {
                        wait_at(point, &arrived, &release)?;
                    }
                    Ok(())
                }))
            }
        }
    }
}

fn wait_at(point: FaultPoint, arrived: &Path, release: &Path) -> Result<()> {
    let mut file = fs::OpenOptions::new().write(true).create_new(true).open(arrived)?;
    writeln!(file, "{point}")?;
    file.sync_all()?;
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        match release.try_exists() {
            Ok(true) => return Ok(()),
            Ok(false) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(10)),
            Ok(false) => return Err(Error::Busy(format!("gate {point} timed out"))),
            Err(error) => return Err(error.into()),
        }
    }
}
