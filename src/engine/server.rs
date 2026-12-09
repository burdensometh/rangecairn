use std::collections::BTreeMap;
use std::io::{self, BufReader, BufWriter, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::engine::{Database, Snapshot, TableInfo};
use crate::{invalid, Error, Result};

use super::maintenance::Background;
use super::operator;
use super::tuning;
use super::protocol::{self, Request, Selector};

const WAIT_FOR_INPUT: Duration = Duration::from_secs(2);
const WAIT_FOR_OUTPUT: Duration = Duration::from_secs(15);

pub(super) struct ServerOptions {
    pub(super) address: SocketAddr,
    pub(super) clients: usize,
    pub(super) snapshots: usize,
    pub(super) maintenance: Option<super::MaintenancePolicy>,
}

struct Server {
    database: Arc<Database>,
    background: Option<Background>,
    snapshots: Mutex<SnapshotRegistry>,
    shutdown: AtomicBool,
}

struct SnapshotRegistry {
    entries: BTreeMap<u64, Snapshot>,
    next: u64,
    limit: usize,
}

pub(super) fn serve(database: Database, options: ServerOptions) -> Result<()> {
    if !options.address.ip().is_loopback() {
        return Err(invalid("the storage service only binds loopback"));
    }
    if !(1..=256).contains(&options.clients) || !(1..=8192).contains(&options.snapshots) {
        return Err(invalid("limits must be 1 through 256 clients and 1 through 8192 snapshots"));
    }
    let listener = TcpListener::bind(options.address)?;
    listener.set_nonblocking(true)?;
    let database = Arc::new(database);
    let background = options.maintenance
        .map(|policy| Background::start(Arc::clone(&database), policy))
        .transpose()?;
    let state = Arc::new(Server {
        database,
        background,
        snapshots: Mutex::new(SnapshotRegistry {
            entries: BTreeMap::new(),
            next: 1,
            limit: options.snapshots,
        }),
        shutdown: AtomicBool::new(false),
    });
    println!("READY {}", listener.local_addr()?);
    io::stdout().flush()?;
    accept(listener, state, options.clients)
}

fn accept(listener: TcpListener, server: Arc<Server>, limit: usize) -> Result<()> {
    let mut workers: Vec<JoinHandle<()>> = Vec::new();
    let result = loop {
        reap(&mut workers);
        if server.shutdown.load(Ordering::Acquire) {
            break Ok(());
        }
        match listener.accept() {
            Ok((mut connection, _)) if workers.len() >= limit => {
                let _ = connection.set_write_timeout(Some(Duration::from_millis(50)));
                let _ = protocol::write_error(&mut connection, &Error::Busy("client connection limit reached".into()));
            }
            Ok((connection, _)) => {
                let worker = Arc::clone(&server);
                match thread::Builder::new()
                    .name("rangecairn-client".into())
                    .spawn(move || {
                        if let Err(error) = serve_client(connection, &worker) {
                            eprintln!("client: {error}");
                        }
                    })
                {
                    Ok(handle) => workers.push(handle),
                    Err(error) => break Err(error.into()),
                }
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5));
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => break Err(error.into()),
        }
    };

    server.shutdown.store(true, Ordering::Release);
    for worker in workers {
        let _ = worker.join();
    }
    result
}

fn reap(workers: &mut Vec<JoinHandle<()>>) {
    let mut index = 0;
    while index < workers.len() {
        if workers[index].is_finished() {
            let finished = workers.swap_remove(index);
            if finished.join().is_err() {
                eprintln!("client worker panicked");
            }
        } else {
            index += 1;
        }
    }
}

fn serve_client(connection: TcpStream, server: &Server) -> Result<()> {
    connection.set_nodelay(true)?;
    connection.set_read_timeout(Some(WAIT_FOR_INPUT))?;
    connection.set_write_timeout(Some(WAIT_FOR_OUTPUT))?;
    let mut input = BufReader::new(connection.try_clone()?);
    let mut output = BufWriter::new(connection);
    let mut line = Vec::new();
    while !server.shutdown.load(Ordering::Acquire) {
        match protocol::read_line(&mut input, &mut line) {
            Ok(true) => {}
            Ok(false) => return Ok(()),
            Err(Error::Io(error))
                if matches!(error.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut) =>
            {
                if line.is_empty() {
                    continue;
                }
                return Err(error.into());
            }
            Err(error) => {
                protocol::write_error(&mut output, &error)?;
                output.flush()?;
                return Ok(());
            }
        }
        let request = std::str::from_utf8(&line)
            .map_err(|_| invalid("command line must be UTF-8"))
            .and_then(Request::parse);
        let result = request.and_then(|request| server.dispatch(request, &mut output));
        if let Err(error) = result {
            if matches!(&error, Error::Io(io_error) if transient_socket_error(io_error)) {
                return Ok(());
            }
            protocol::write_error(&mut output, &error)?;
        }
        output.flush()?;
    }
    Ok(())
}

fn transient_socket_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::TimedOut
            | io::ErrorKind::WouldBlock
    )
}

impl Server {
    fn dispatch(&self, request: Request, output: &mut impl Write) -> Result<()> {
        let db = &self.database;
        match request {
            Request::Ping => writeln!(output, "OK pong")?,
            Request::Batch(mutations) => {
                let result = db.commit(mutations)?;
                if let Some(background) = &self.background {
                    let _ = background.notify();
                }
                writeln!(output, "OK commit {} {}", result.first, result.last)?;
            }
            Request::ReadRange(bounds, direction, limit) => {
                let read = db.read_range(&bounds)?;
                let scan = read.snapshot.scan(&bounds, direction, limit)?;
                writeln!(
                    output,
                    "OK range-read guard={} baseline={} rows={} more={}",
                    read.guard,
                    read.baseline,
                    scan.rows.len(),
                    u8::from(scan.more)
                )?;
                for row in scan.rows {
                    protocol::write_row(output, row, "ROW ")?;
                }
            }
            Request::GuardedCommit(guard, mutations) => {
                let result = db.commit_guarded(guard, mutations)?;
                if let Some(background) = &self.background {
                    let _ = background.notify();
                }
                match result {
                    crate::guard::GuardedOutcome::Committed { first, last } => {
                        writeln!(output, "OK guarded-commit guard={guard} commit {first} {last}")?;
                    }
                    crate::guard::GuardedOutcome::Conflicted { guard } => {
                        writeln!(output, "OK guarded-conflict guard={guard}")?;
                    }
                }
            }
            Request::ReleaseGuard(guard) => {
                db.release_guard(guard)?;
                writeln!(output, "OK guard-released {guard}")?;
            }
            Request::Get(view, key) => {
                let view = self.view(view)?;
                match view.read(&key)? {
                    Some(row) => protocol::write_row(output, row, "OK row ")?,
                    None => writeln!(output, "OK missing")?,
                }
            }
            Request::Lookup(view, keys) => {
                let view = self.view(view)?;
                let rows = view.lookup(&keys)?;
                writeln!(output, "OK lookup {} {}", rows.len(), view.sequence())?;
                for row in rows {
                    match row {
                        Some(row) => protocol::write_row(output, row, "ROW ")?,
                        None => writeln!(output, "ROW missing")?,
                    }
                }
            }
            Request::Scan(view, direction, bounds, limit) => {
                let view = self.view(view)?;
                let scan = view.scan(&bounds, direction, limit)?;
                writeln!(output, "OK scan {} {} {}", scan.rows.len(), view.sequence(), u8::from(scan.more))?;
                for row in scan.rows {
                    protocol::write_row(output, row, "ROW ")?;
                }
            }
            Request::Snapshot => {
                let snapshot = db.snapshot()?;
                let seq = snapshot.sequence();
                let epoch = snapshot.epoch();
                let id = self.registry()?.add(snapshot)?;
                writeln!(output, "OK snapshot {id} {seq} {epoch}")?;
            }
            Request::Drop(id) => {
                self.registry()?.remove(id)?;
                writeln!(output, "OK dropped {id}")?;
            }
            Request::Flush => {
                let report = db.flush()?;
                writeln!(
                    output,
                    "OK flush epoch={} floor={} table={} operations={}",
                    report.epoch,
                    report.floor,
                    report.new_table.unwrap_or(0),
                    report.operations
                )?;
            }
            Request::Compact(level, bounds) => {
                if let Some(report) = db.compact(level, &bounds)? {
                    writeln!(
                        output,
                        "OK compact before={} epoch={} destination={} input_bytes={} output_bytes={} points={} ranges={} inputs={} outputs={}",
                        report.before_epoch, report.published_epoch, report.destination,
                        report.input_bytes, report.output_bytes, report.output_points, report.output_ranges,
                        id_list(&report.inputs), id_list(&report.outputs)
                    )?;
                } else {
                    writeln!(output, "OK compact empty")?;
                }
            }
            Request::Plan(level, bounds) => operator::write_plan(output, db.plan(level, &bounds)?)?,
            Request::Audit => operator::write_audit(output, db.audit()?)?,
            Request::Inventory => operator::write_inventory(output, db.inventory()?)?,
            Request::Timeline(after, limit) => operator::write_timeline(output, db.timeline(after, limit)?)?,
            Request::Maintenance(request) => tuning::dispatch(request, self.background.as_ref(), output)?,
            Request::Collect => writeln!(output, "OK collect {}", db.collect()?)?,
            Request::Status => {
                let report = db.status()?;
                writeln!(
                    output,
                    "OK status epoch={} sequence={} floor={} active_ops={} active_bytes={} wal_bytes={} l0={} l1={} l2={} retired={} pinned={} block_reads={} writable={}",
                    report.epoch, report.sequence, report.floor, report.active_operations,
                    report.active_bytes, report.wal_bytes, report.level_files[0], report.level_files[1],
                    report.level_files[2], report.retired_files, report.pinned_files, report.block_reads,
                    u8::from(report.writable)
                )?;
            }
            Request::Tables => {
                let tables = db.tables()?;
                writeln!(output, "OK tables {}", tables.len())?;
                for table in tables {
                    write_table(output, table)?;
                }
            }
            Request::Opened => {
                let report = db.opened();
                writeln!(
                    output,
                    "OK opened epoch={} floor={} tables={} orphans={} sequence={} valid_bytes={} discarded_bytes={} skipped_batches={} replayed_batches={} replayed_ops={}",
                    report.epoch, report.durable_floor, report.tables, report.removed_orphans,
                    report.replay.high, report.replay.valid_bytes, report.replay.discarded_bytes,
                    report.replay.skipped_batches, report.replay.replayed_batches,
                    report.replay.replayed_operations
                )?;
            }
            Request::Verify => {
                let report = db.verify()?;
                writeln!(
                    output,
                    "OK verify epoch={} tables={} points={} ranges={} bytes={}",
                    report.epoch, report.files, report.points, report.intervals, report.bytes
                )?;
            }
            Request::Shutdown => {
                writeln!(output, "OK shutdown")?;
                output.flush()?;
                self.shutdown.store(true, Ordering::Release);
            }
        }
        Ok(())
    }

    fn view(&self, selector: Selector) -> Result<Snapshot> {
        match selector {
            Selector::Latest => self.database.snapshot(),
            Selector::Snapshot(id) => self.registry()?.find(id),
        }
    }

    fn registry(&self) -> Result<std::sync::MutexGuard<'_, SnapshotRegistry>> {
        self.snapshots.lock().map_err(|_| Error::Closed("snapshot registry lock poisoned".into()))
    }
}

impl SnapshotRegistry {
    fn add(&mut self, snapshot: Snapshot) -> Result<u64> {
        if self.entries.len() >= self.limit {
            return Err(Error::Busy("snapshot limit reached".into()));
        }
        let id = self.next;
        self.next = self.next.checked_add(1).ok_or_else(|| invalid("snapshot identity exhausted"))?;
        self.entries.insert(id, snapshot);
        Ok(id)
    }

    fn find(&self, id: u64) -> Result<Snapshot> {
        self.entries.get(&id).cloned().ok_or_else(|| Error::Stale(format!("snapshot {id} unavailable")))
    }

    fn remove(&mut self, id: u64) -> Result<()> {
        self.entries.remove(&id).map(|_| ()).ok_or_else(|| Error::Stale(format!("snapshot {id} unavailable")))
    }
}

fn id_list(ids: &[u64]) -> String {
    ids.iter().map(u64::to_string).collect::<Vec<_>>().join(",")
}

fn write_table(output: &mut impl Write, info: TableInfo) -> Result<()> {
    write!(
        output,
        "TABLE {} {} {} {} {} {} {} {:08x} ",
        info.id, info.level, info.first_sequence, info.last_sequence, info.points,
        info.intervals, info.bytes, info.checksum
    )?;
    protocol::write_hex(output, &info.first_key)?;
    output.write_all(b" ")?;
    protocol::write_hex(output, &info.last_key)?;
    writeln!(output, " {}", u8::from(info.includes_last))?;
    Ok(())
}
