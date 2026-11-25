use std::io::Write;

use crate::engine::{MaintenancePolicy, MaintenanceStatus};
use crate::{invalid, Error, Result};

use super::maintenance::Background;
use super::protocol::number;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MaintenanceRequest {
    Status,
    Wake,
    Pause,
    Resume,
}

pub(super) fn parse_request(text: Option<&str>) -> Result<MaintenanceRequest> {
    match text {
        None | Some("status") => Ok(MaintenanceRequest::Status),
        Some("wake") => Ok(MaintenanceRequest::Wake),
        Some("pause") => Ok(MaintenanceRequest::Pause),
        Some("resume") => Ok(MaintenanceRequest::Resume),
        _ => Err(invalid("maintenance accepts status, wake, pause or resume")),
    }
}

pub(super) fn parse_policy(text: &str) -> Result<MaintenancePolicy> {
    if text == "default" {
        return Ok(MaintenancePolicy::default());
    }
    let mut fields = text.split(',');
    let mut next = |label| {
        fields.next().ok_or_else(|| invalid(format!("maintenance policy requires {label}")))
    };
    let flush_bytes = number(next("flush bytes")?, "flush bytes")?;
    let level_zero_files = number(next("L0 file count")?, "L0 file count")?;
    let level_one_files = number(next("L1 file count")?, "L1 file count")?;
    let collect_unpinned = match fields.next() {
        Some("collect") | None => true,
        Some("keep") => false,
        Some(_) => return Err(invalid("maintenance cleanup must be collect or keep")),
    };
    if fields.next().is_some() {
        return Err(invalid("too many maintenance policy fields"));
    }
    let policy = MaintenancePolicy {
        flush_bytes,
        level_zero_files,
        level_one_files,
        collect_unpinned,
    };
    policy.validate()?;
    Ok(policy)
}

pub(super) fn dispatch(
    request: MaintenanceRequest,
    worker: Option<&Background>,
    output: &mut impl Write,
) -> Result<()> {
    if request == MaintenanceRequest::Status && worker.is_none() {
        writeln!(output, "OK maintenance disabled")?;
        return Ok(());
    }
    let worker = worker.ok_or_else(|| Error::Closed("automatic maintenance is disabled".into()))?;
    match request {
        MaintenanceRequest::Wake => {
            writeln!(output, "OK maintenance requested={}", worker.notify()?)?;
        }
        MaintenanceRequest::Status => write_status(output, worker.state()?)?,
        MaintenanceRequest::Pause => write_status(output, worker.pause(true)?)?,
        MaintenanceRequest::Resume => write_status(output, worker.pause(false)?)?,
    }
    Ok(())
}

fn write_status(output: &mut impl Write, status: MaintenanceStatus) -> Result<()> {
    let message = status.last_error.unwrap_or_default().into_bytes();
    write!(
        output,
        "OK maintenance requested={} observed={} epoch={} sequence={} flushes={} l0_merges={} l1_merges={} removed={} failures={} pending={} running={} paused={} stopped={} error=",
        status.requested,
        status.observed,
        status.last_epoch,
        status.last_sequence,
        status.flushes,
        status.merges[0],
        status.merges[1],
        status.removed,
        status.failures,
        u8::from(status.pending),
        u8::from(status.running),
        u8::from(status.paused),
        u8::from(status.stopped)
    )?;
    super::protocol::write_hex(output, &message)?;
    writeln!(output)?;
    Ok(())
}
