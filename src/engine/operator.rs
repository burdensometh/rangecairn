use std::io::Write;

use crate::engine::{
    AuditReport, ExplainRecord, ExplainRecordKind, ExplainReport, InventoryFile, MergePreview,
    RecordLocation, WalTimeline,
};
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

pub(super) fn write_explain(output: &mut impl Write, report: ExplainReport) -> Result<()> {
    let value = report.value.as_deref().unwrap_or(b"");
    writeln!(
        output,
        "OK explain {} {} {} {}",
        report.status.name(),
        report.cutoff,
        report.records.len(),
        hex_string(value)
    )?;
    for record in report.records {
        write_record(output, record)?;
    }
    Ok(())
}

fn write_record(output: &mut impl Write, record: ExplainRecord) -> Result<()> {
    let location = match record.location {
        RecordLocation::Active => "active".to_owned(),
        RecordLocation::Table(id) => format!("table-{id:020}"),
    };
    match record.kind {
        ExplainRecordKind::Put(value) => {
            write!(output, "EVENT {} put {} ", record.sequence, location)?;
            write_hex(output, &value)?;
            writeln!(output)?;
        }
        ExplainRecordKind::PointDelete => {
            writeln!(output, "EVENT {} point-delete {}", record.sequence, location)?;
        }
        ExplainRecordKind::RangeDelete {
            fragment_start,
            fragment_end,
            origin_start,
            origin_end,
        } => {
            write!(
                output,
                "EVENT {} range-delete {} fragment ",
                record.sequence, location
            )?;
            write_hex(output, &fragment_start)?;
            output.write_all(b":")?;
            write_hex(output, &fragment_end)?;
            output.write_all(b" origin ")?;
            write_hex(output, &origin_start)?;
            output.write_all(b":")?;
            write_hex(output, &origin_end)?;
            writeln!(output)?;
        }
    }
    Ok(())
}

fn hex_string(bytes: &[u8]) -> String {
    if bytes.is_empty() {
        return ".".to_owned();
    }
    let mut out = String::with_capacity(bytes.len() * 2);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in bytes {
        out.push(HEX[usize::from(byte >> 4)] as char);
        out.push(HEX[usize::from(byte & 0x0f)] as char);
    }
    out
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
