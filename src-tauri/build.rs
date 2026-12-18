use std::{
    fs,
    path::{Path, PathBuf},
};

fn main() {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let icon_path = manifest_dir.join("icons").join("icon.png");
    write_placeholder_icon(&icon_path).expect("generate Tauri build icon");
    tauri_build::build();
}

fn write_placeholder_icon(path: &Path) -> std::io::Result<()> {
    if path.is_file() {
        return Ok(());
    }

    let parent = path.parent().expect("icon has a parent directory");
    fs::create_dir_all(parent)?;

    // A small, deterministic 64x64 RGBA PNG avoids requiring a checked-in
    // binary asset during the early native migration. The visual app icon
    // will be added with the product branding later.
    let mut scanlines = Vec::with_capacity(64 * (1 + 64 * 4));
    for _ in 0..64 {
        scanlines.extend_from_slice(&[0]); // PNG filter: None
        for x in 0..64 {
            let (red, green, blue) = if (16..48).contains(&x) {
                (38_u8, 105_u8, 72_u8)
            } else {
                (30_u8, 43_u8, 55_u8)
            };
            scanlines.extend_from_slice(&[red, green, blue, 255]);
        }
    }

    let mut zlib = vec![0x78, 0x01];
    let mut offset = 0;
    while offset < scanlines.len() {
        let length = (scanlines.len() - offset).min(u16::MAX as usize);
        let final_block = offset + length == scanlines.len();
        zlib.push(if final_block { 1 } else { 0 });
        zlib.extend_from_slice(&(length as u16).to_le_bytes());
        zlib.extend_from_slice(&(!(length as u16)).to_le_bytes());
        zlib.extend_from_slice(&scanlines[offset..offset + length]);
        offset += length;
    }
    zlib.extend_from_slice(&adler32(&scanlines).to_be_bytes());

    let mut png = b"\x89PNG\r\n\x1a\n".to_vec();
    let mut header = Vec::with_capacity(13);
    header.extend_from_slice(&64_u32.to_be_bytes());
    header.extend_from_slice(&64_u32.to_be_bytes());
    header.extend_from_slice(&[8, 6, 0, 0, 0]); // RGBA, 8-bit, default compression/filter
    append_chunk(&mut png, b"IHDR", &header);
    append_chunk(&mut png, b"IDAT", &zlib);
    append_chunk(&mut png, b"IEND", &[]);
    fs::write(path, png)
}

fn append_chunk(output: &mut Vec<u8>, kind: &[u8; 4], data: &[u8]) {
    output.extend_from_slice(&(data.len() as u32).to_be_bytes());
    output.extend_from_slice(kind);
    output.extend_from_slice(data);

    let mut crc_input = Vec::with_capacity(kind.len() + data.len());
    crc_input.extend_from_slice(kind);
    crc_input.extend_from_slice(data);
    output.extend_from_slice(&crc32(&crc_input).to_be_bytes());
}

fn adler32(bytes: &[u8]) -> u32 {
    const MODULUS: u32 = 65_521;
    let mut a = 1_u32;
    let mut b = 0_u32;
    for byte in bytes {
        a = (a + u32::from(*byte)) % MODULUS;
        b = (b + a) % MODULUS;
    }
    (b << 16) | a
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = !0_u32;
    for byte in bytes {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0xEDB8_8320
            } else {
                crc >> 1
            };
        }
    }
    !crc
}
