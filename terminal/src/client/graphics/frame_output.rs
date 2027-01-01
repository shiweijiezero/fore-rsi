use std::collections::HashSet;
use std::io::{self, Write as _};
use std::sync::{Mutex, OnceLock};

use crate::kitty_graphics::{GraphicsOperation, GraphicsOutput};
use crate::protocol::{render_ansi, FrameData};
use base64::Engine as _;

/// Local output only; raw uploads are never added to a published frame codec.
#[derive(Debug)]
pub(crate) struct ComposedFrame {
    pub(crate) frame: FrameData,
    pub(crate) graphics: GraphicsOutput,
}

impl From<FrameData> for ComposedFrame {
    fn from(mut frame: FrameData) -> Self {
        let graphics = GraphicsOutput::from_bytes(std::mem::take(&mut frame.graphics));
        Self { frame, graphics }
    }
}

impl std::ops::Deref for ComposedFrame {
    type Target = FrameData;

    fn deref(&self) -> &Self::Target {
        &self.frame
    }
}

static RECEIVED_KITTY_GRAPHICS_IDS: OnceLock<Mutex<HashSet<u32>>> = OnceLock::new();

pub(in crate::client) fn write_composed_frame(
    mut writer: impl io::Write,
    encoded: &[u8],
    graphics: &GraphicsOutput,
    files: &mut crate::client::clipboard::image_files::FileTransport,
) -> io::Result<()> {
    if graphics.is_empty() {
        return writer.write_all(encoded);
    }
    let mut writer = io::BufWriter::with_capacity(64 * 1024, writer);
    let insertion = render_ansi::final_sync_output_end(encoded).unwrap_or(encoded.len());
    writer.write_all(&encoded[..insertion])?;
    writer.write_all(b"\x1b7")?;
    for operation in &graphics.operations {
        match operation {
            GraphicsOperation::Bytes(bytes) => {
                record_received_kitty_graphics(bytes);
                writer.write_all(bytes)?;
            }
            GraphicsOperation::Upload { control, data } => {
                let file_eligible = control
                    .split(',')
                    .any(|part| matches!(part, "f=24" | "f=32" | "f=100"));
                if file_eligible {
                    if let Some(path) = files
                        .probe()
                        .and_then(|path| path.to_str().map(str::to_owned))
                    {
                        let path =
                            base64::engine::general_purpose::STANDARD.encode(path.as_bytes());
                        write!(writer, "\x1b_Ga=q,t=t,f=32,s=1,v=1,i=1,q=2;{path}\x1b\\")?;
                    }
                }
                let path = file_eligible.then(|| files.prepare(data)).flatten();
                let header = format!("\x1b_G{control};\x1b\\");
                record_received_kitty_graphics(header.as_bytes());
                if let Some(path) = path.as_ref().and_then(|path| path.to_str()) {
                    let control = control.replace(",t=d,", ",t=t,");
                    let path = base64::engine::general_purpose::STANDARD.encode(path.as_bytes());
                    write!(writer, "\x1b_G{control};{path}\x1b\\")?;
                } else {
                    crate::kitty_graphics::write_kitty_data(&mut writer, control, data)?;
                }
            }
        }
    }
    writer.write_all(b"\x1b8")?;
    writer.write_all(&encoded[insertion..])?;
    io::Write::flush(&mut writer)
}

pub(in crate::client) fn write_encoded_frame_with_graphics(
    mut writer: impl io::Write,
    encoded: &[u8],
    graphics: &[u8],
) -> io::Result<()> {
    if graphics.is_empty() {
        return writer.write_all(encoded);
    }

    let insertion = render_ansi::final_sync_output_end(encoded).unwrap_or(encoded.len());

    writer.write_all(&encoded[..insertion])?;
    record_received_kitty_graphics(graphics);
    writer.write_all(b"\x1b7")?;
    writer.write_all(graphics)?;
    writer.write_all(b"\x1b8")?;
    writer.write_all(&encoded[insertion..])
}

pub(in crate::client) fn contains_kitty_graphics_bytes(bytes: &[u8]) -> bool {
    bytes.windows(3).any(|window| window == b"\x1b_G")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KittyGraphicsTrackingOp {
    Insert(u32),
    DeleteId(u32),
    DeleteAll,
}

pub(in crate::client) fn record_received_kitty_graphics(bytes: &[u8]) {
    let ops = kitty_graphics_tracking_ops(bytes);
    if ops.is_empty() {
        return;
    }
    let set = RECEIVED_KITTY_GRAPHICS_IDS.get_or_init(|| Mutex::new(HashSet::new()));
    if let Ok(mut set) = set.lock() {
        apply_kitty_graphics_tracking_ops(&mut set, &ops);
    }
}

fn apply_kitty_graphics_tracking_ops(set: &mut HashSet<u32>, ops: &[KittyGraphicsTrackingOp]) {
    for &op in ops {
        match op {
            KittyGraphicsTrackingOp::Insert(id) => {
                set.insert(id);
            }
            KittyGraphicsTrackingOp::DeleteId(id) => {
                set.remove(&id);
            }
            KittyGraphicsTrackingOp::DeleteAll => {
                set.clear();
            }
        }
    }
}

pub(in crate::client) fn clear_received_kitty_graphics(
    mut writer: impl io::Write,
) -> io::Result<()> {
    let Some(set) = RECEIVED_KITTY_GRAPHICS_IDS.get() else {
        return Ok(());
    };
    let Ok(mut set) = set.lock() else {
        return Ok(());
    };
    for id in set.drain() {
        write!(writer, "\x1b_Ga=d,d=I,i={id},q=2;\x1b\\")?;
    }
    writer.flush()
}

#[cfg(test)]
pub(in crate::client) fn kitty_graphics_image_ids(bytes: &[u8]) -> Vec<u32> {
    kitty_graphics_tracking_ops(bytes)
        .into_iter()
        .filter_map(|op| match op {
            KittyGraphicsTrackingOp::Insert(id) => Some(id),
            KittyGraphicsTrackingOp::DeleteId(_) | KittyGraphicsTrackingOp::DeleteAll => None,
        })
        .collect()
}

fn kitty_graphics_tracking_ops(bytes: &[u8]) -> Vec<KittyGraphicsTrackingOp> {
    let mut ops = Vec::new();
    let mut index = 0usize;
    while let Some(start) = find_subslice(&bytes[index..], b"\x1b_G") {
        let command_start = index + start + 3;
        let Some(end) = find_subslice(&bytes[command_start..], b"\x1b\\") else {
            break;
        };
        let command = &bytes[command_start..command_start + end];
        if let Some(op) = kitty_graphics_command_tracking_op(command) {
            ops.push(op);
        }
        index = command_start + end + 2;
    }
    ops
}

fn kitty_graphics_command_tracking_op(command: &[u8]) -> Option<KittyGraphicsTrackingOp> {
    let header_end = command
        .iter()
        .position(|byte| *byte == b';')
        .unwrap_or(command.len());
    let mut action: Option<&[u8]> = None;
    let mut delete_selector: Option<&[u8]> = None;
    let mut image_id: Option<u32> = None;
    let mut has_placement_id = false;
    for part in command[..header_end].split(|byte| *byte == b',') {
        if let Some(value) = part.strip_prefix(b"a=") {
            action = Some(value);
        } else if let Some(value) = part.strip_prefix(b"d=") {
            delete_selector = Some(value);
        } else if part.starts_with(b"p=") {
            has_placement_id = true;
        } else if let Some(value) = part.strip_prefix(b"i=") {
            if let Some(id) = std::str::from_utf8(value)
                .ok()
                .and_then(|text| text.parse::<u32>().ok())
            {
                image_id = Some(id);
            }
        }
    }
    match action {
        Some(b"d") => match delete_selector {
            Some(b"A") => Some(KittyGraphicsTrackingOp::DeleteAll),
            Some(b"I") if !has_placement_id => image_id.map(KittyGraphicsTrackingOp::DeleteId),
            _ => None,
        },
        None | Some(b"t" | b"T" | b"p") => image_id.map(KittyGraphicsTrackingOp::Insert),
        Some(_) => None,
    }
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || needle.len() > haystack.len() {
        return None;
    }
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placement_only_kitty_deletes_preserve_resident_image_ids_while_freeing_deletes_evict() {
        let mut tracked = HashSet::new();
        let ops = kitty_graphics_tracking_ops(
            b"\x1b_Ga=t,i=42,q=2;AAAA\x1b\\\x1b_Ga=T,i=99,q=2;BBBB\x1b\\",
        );
        apply_kitty_graphics_tracking_ops(&mut tracked, &ops);
        assert_eq!(tracked, HashSet::from([42, 99]));

        // Placement-only deletes (lowercase d=i, d=a, omitted d=, or d=I with p=) keep resident images.
        let placement_deletes = kitty_graphics_tracking_ops(
            b"\x1b_Ga=d,d=i,i=42,p=1,q=2;\x1b\\\x1b_Ga=d,d=a,q=2;\x1b\\\x1b_Ga=d,q=2;\x1b\\\x1b_Ga=d,d=I,i=42,p=2,q=2;\x1b\\",
        );
        assert!(placement_deletes.is_empty());
        apply_kitty_graphics_tracking_ops(&mut tracked, &placement_deletes);
        assert_eq!(tracked, HashSet::from([42, 99]));

        // Uppercase d=I without p= frees image 42 without re-inserting it.
        let free_one = kitty_graphics_tracking_ops(b"\x1b_Ga=d,d=I,i=42,q=2;\x1b\\");
        assert_eq!(free_one, vec![KittyGraphicsTrackingOp::DeleteId(42)]);
        apply_kitty_graphics_tracking_ops(&mut tracked, &free_one);
        assert_eq!(tracked, HashSet::from([99]));

        // Uppercase d=A frees all resident images.
        let free_all = kitty_graphics_tracking_ops(b"\x1b_Ga=d,d=A,q=2;\x1b\\");
        assert_eq!(free_all, vec![KittyGraphicsTrackingOp::DeleteAll]);
        apply_kitty_graphics_tracking_ops(&mut tracked, &free_all);
        assert!(tracked.is_empty());
    }
}
