use std::io::Write;

use crate::engine::{AuditReport, InventoryFile, MergePreview, WalTimeline};
use crate::Result;

use super::protocol::write_hex;

pub(super) fn write_audit(output: &mut impl Write, report: AuditReport) -> Result<()> {
    writeln!(
        output,
        "OK audit {} epoch={} floor={} sequence={} batches={} durable_points={} durable_ranges={} fragments={} active_points={} active_ranges={}",
        report.files.len(),
        report.epoch,
        report.floor,
        report.sequence,
        report.complete_batches,
        report.durable_points,
        report.durable_ranges,
        report.physical_range_fragments,
        report.active_points,
        report.active_ranges
    )?;
    for file in report.files {
        write_file(output, file)?;
    }
    Ok(())
}

pub(super) fn write_inventory(output: &mut impl Write, files: Vec<InventoryFile>) -> Result<()> {
    writeln!(output, "OK inventory {}", files.len())?;
    for file in files {
        write_file(output, file)?;
    }
    Ok(())
}

pub(super) fn write_timeline(output: &mut impl Write, timeline: WalTimeline) -> Result<()> {
    let next = timeline.next.map_or_else(|| "-".to_owned(), |sequence| sequence.to_string());
    writeln!(
        output,
        "OK timeline {} sequence={} floor={} verified_bytes={} next={next}",
        timeline.batches.len(), timeline.sequence, timeline.durable_floor, timeline.verified_bytes
    )?;
    for batch in timeline.batches {
        writeln!(
            output,
            "BATCH {} {} {} {} {} {} {} {}",
            batch.first, batch.last, batch.offset, batch.bytes, u8::from(batch.flushed),
            batch.puts, batch.deletes, batch.ranges
        )?;
    }
    Ok(())
}

fn write_file(output: &mut impl Write, file: InventoryFile) -> Result<()> {
    write!(output, "FILE {} {} ", file.kind.name(), file.bytes)?;
    write_hex(output, file.name.as_bytes())?;
    output.write_all(b"\n")?;
    Ok(())
}

pub(super) fn write_plan(output: &mut impl Write, plan: MergePreview) -> Result<()> {
    let unaffected = if plan.unaffected.is_empty() {
        "-".to_owned()
    } else {
        plan.unaffected.iter().map(u64::to_string).collect::<Vec<_>>().join(",")
    };
    writeln!(
        output,
        "OK plan {} epoch={} source={} destination={} bytes={} budget={} unaffected={unaffected}",
        plan.inputs.len(),
        plan.epoch,
        plan.source,
        plan.destination,
        plan.input_bytes,
        plan.work_limit
    )?;
    for input in plan.inputs {
        write!(
            output,
            "INPUT {} {} {} {} ",
            input.id, input.level, input.bytes, input.reason.name()
        )?;
        write_hex(output, &input.first)?;
        output.write_all(b" ")?;
        write_hex(output, &input.last)?;
        writeln!(output, " {}", u8::from(input.includes_last))?;
    }
    Ok(())
}
