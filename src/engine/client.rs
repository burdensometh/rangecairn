use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

use crate::{invalid, Error, Result};

use super::protocol::{self, number};

pub(super) fn stream(address: SocketAddr) -> Result<u8> {
    let mut connection = Session::connect(address)?;
    let mut input = io::stdin().lock();
    let mut output = BufWriter::new(io::stdout().lock());
    let mut request = Vec::new();
    let mut failures = false;
    while protocol::read_line(&mut input, &mut request)? {
        if request.iter().all(|byte| byte.is_ascii_whitespace()) {
            continue;
        }
        let result = connection.transfer(&request, &mut output)?;
        failures |= result.rejected;
        output.flush()?;
        if result.shutting_down {
            break;
        }
    }
    Ok(if failures { 2 } else { 0 })
}

pub(super) fn single(address: SocketAddr, line: &str) -> Result<u8> {
    let mut payload = line.as_bytes().to_vec();
    payload.push(b'\n');
    let mut output = BufWriter::new(io::stdout().lock());
    let mut connection = Session::connect(address)?;
    let result = connection.transfer(&payload, &mut output)?;
    output.flush()?;
    Ok(if result.rejected { 2 } else { 0 })
}

struct Session {
    input: BufReader<TcpStream>,
    output: TcpStream,
    line: Vec<u8>,
}

struct Turn {
    rejected: bool,
    shutting_down: bool,
}

impl Session {
    fn connect(address: SocketAddr) -> Result<Self> {
        if !address.ip().is_loopback() {
            return Err(invalid("request address must be loopback"));
        }
        let output = TcpStream::connect_timeout(&address, Duration::from_secs(5))?;
        output.set_nodelay(true)?;
        output.set_write_timeout(Some(Duration::from_secs(15)))?;
        output.set_read_timeout(Some(Duration::from_secs(60)))?;
        let input = BufReader::new(output.try_clone()?);
        Ok(Self { input, output, line: Vec::new() })
    }

    fn transfer(&mut self, command: &[u8], display: &mut impl Write) -> Result<Turn> {
        if command.len() > protocol::MAX_REQUEST || command.last() != Some(&b'\n') {
            return Err(invalid("invalid protocol request length or termination"));
        }
        self.output.write_all(command)?;
        self.read_header()?;
        let reply = frame_header(&self.line)?;
        display.write_all(&self.line)?;
        for _ in 0..reply.rows {
            self.read_row(reply.prefix)?;
            display.write_all(&self.line)?;
        }
        Ok(Turn {
            rejected: reply.rejected,
            shutting_down: reply.shutting_down,
        })
    }

    fn read_header(&mut self) -> Result<()> {
        if protocol::read_line(&mut self.input, &mut self.line)? {
            Ok(())
        } else {
            Err(Error::Closed("server closed without a response".into()))
        }
    }

    fn read_row(&mut self, prefix: &[u8]) -> Result<()> {
        if !protocol::read_line(&mut self.input, &mut self.line)? {
            return Err(Error::Closed("server ended a response before all rows arrived".into()));
        }
        if !self.line.starts_with(prefix) {
            return Err(Error::Closed("unexpected row kind in server response".into()));
        }
        Ok(())
    }
}

struct Frame {
    rejected: bool,
    shutting_down: bool,
    rows: usize,
    prefix: &'static [u8],
}

fn frame_header(bytes: &[u8]) -> Result<Frame> {
    let header = std::str::from_utf8(bytes).map_err(|_| Error::Closed("invalid reply text".into()))?;
    let mut fields = header.split_ascii_whitespace();
    let rejected = match fields.next() {
        Some("OK") => false,
        Some("ERR") => true,
        _ => return Err(Error::Closed("unknown response status".into())),
    };
    let kind = fields.next().ok_or_else(|| Error::Closed("no reply status detail".into()))?;
    let prefix: &'static [u8] = if rejected {
        b""
    } else {
        match kind {
            "scan" | "lookup" => b"ROW ",
            "tables" => b"TABLE ",
            "inventory" | "audit" => b"FILE ",
            "plan" => b"INPUT ",
            "timeline" => b"BATCH ",
            "explain" => b"EVENT ",
            _ => b"",
        }
    };
    let rows = if prefix.is_empty() {
        0
    } else if kind == "explain" {
        // `OK explain <status> <cutoff> <count> <value>`
        let _status = fields
            .next()
            .ok_or_else(|| Error::Closed("missing explain status".to_owned()))?;
        let _cutoff = fields
            .next()
            .ok_or_else(|| Error::Closed("missing explain cutoff".to_owned()))?;
        number(
            fields
                .next()
                .ok_or_else(|| Error::Closed("missing response count".to_owned()))?,
            "response count",
        )?
    } else {
        // All other multi-line replies use `OK <kind> <count> ...`.
        number(
            fields
                .next()
                .ok_or_else(|| Error::Closed("missing response count".to_owned()))?,
            "response count",
        )?
    };
    Ok(Frame {
        rejected,
        shutting_down: !rejected && kind == "shutdown",
        rows,
        prefix,
    })
}
