//! Whether bytes are an MP3, for the stream's container probing.
//! (The MP3 encoder that downloads converted to was a GUI feature and is gone.)

/// Whether a file starts as MP3 does: its ID3v2 tag, or a Layer III frame header.
pub fn is_mp3(head: &[u8]) -> bool {
    // 11 sync bits, then the layer bits (01 = Layer III). AAC's ADTS frames, which also
    // start with sync bits, have layer 00.
    head.starts_with(b"ID3") || matches!(head, [0xff, b, ..] if b & 0xe6 == 0xe2)
}
