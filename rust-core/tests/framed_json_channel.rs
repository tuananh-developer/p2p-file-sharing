use std::io::Cursor;

use p2p_core::protocol::{FramedJsonChannel, MAX_FRAME_BYTES};
use serde_json::json;
use tokio::io::{
    duplex, split, AsyncReadExt, AsyncWriteExt, BufReader,
};

#[tokio::test]
async fn reads_multiple_utf8_json_lines_and_accepts_crlf() {
    let mut input = br#"{"message":"xin chao"}
{"number":2}"#
        .to_vec();
    input.extend_from_slice(b"\r\n");
    let reader = BufReader::new(Cursor::new(input));
    let mut channel = FramedJsonChannel::new(reader, tokio::io::sink());

    assert_eq!(
        channel.read_json().await.unwrap().unwrap(),
        json!({"message": "xin chao"})
    );
    assert_eq!(
        channel.read_json().await.unwrap().unwrap(),
        json!({"number": 2})
    );
    assert_eq!(channel.read_json().await.unwrap(), None);
}

#[tokio::test]
async fn returns_none_only_for_eof_before_a_new_frame() {
    let reader = BufReader::new(Cursor::new(Vec::<u8>::new()));
    let mut channel = FramedJsonChannel::new(reader, tokio::io::sink());
    assert_eq!(channel.read_json().await.unwrap(), None);
}

#[tokio::test]
async fn partial_frame_eof_is_an_unexpected_eof_error() {
    let reader = BufReader::new(Cursor::new(br#"{"unfinished":true}"#.to_vec()));
    let mut channel = FramedJsonChannel::new(reader, tokio::io::sink());

    let error = channel.read_json().await.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
    assert_eq!(
        error.to_string(),
        "Peer closed the stream in the middle of a frame."
    );
}

#[tokio::test]
async fn invalid_json_and_non_object_json_frames_are_rejected() {
    for input in [
        b"{not-json}\n".to_vec(),
        b"[1,2,3]\n".to_vec(),
        b"null\n".to_vec(),
        b"\"plain string\"\n".to_vec(),
    ] {
        let reader = BufReader::new(Cursor::new(input));
        let mut channel = FramedJsonChannel::new(reader, tokio::io::sink());
        let error = channel.read_json().await.unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(error.to_string(), "Invalid JSON frame.");
    }
}

#[tokio::test]
async fn rejects_inbound_frames_larger_than_64_kib() {
    let mut input = vec![b'a'; MAX_FRAME_BYTES + 1];
    input.push(b'\n');
    let reader = BufReader::new(Cursor::new(input));
    let mut channel = FramedJsonChannel::new(reader, tokio::io::sink());

    let error = channel.read_json().await.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(
        error.to_string(),
        format!("Protocol frame exceeds {MAX_FRAME_BYTES} bytes.")
    );
}

#[tokio::test]
async fn accepts_a_frame_exactly_at_the_64_kib_limit() {
    // {"x":" is six bytes and "} is two bytes for this ASCII-only payload.
    let value = json!({"x": "a".repeat(MAX_FRAME_BYTES - 8)});
    let mut input = serde_json::to_vec(&value).unwrap();
    assert_eq!(input.len(), MAX_FRAME_BYTES);
    input.push(b'\n');

    let reader = BufReader::new(Cursor::new(input));
    let mut channel = FramedJsonChannel::new(reader, tokio::io::sink());
    assert_eq!(channel.read_json().await.unwrap(), Some(value));
}

#[tokio::test]
async fn writes_json_followed_by_lf_and_flushes() {
    let value = json!({"type": "request", "protocolVersion": 1});
    let mut expected = serde_json::to_vec(&value).unwrap();
    expected.push(b'\n');

    let (client, mut server) = duplex(4096);
    let (read_half, write_half) = split(client);
    let channel = FramedJsonChannel::new(BufReader::new(read_half), write_half);

    channel.write_json(&value).await.unwrap();
    let mut actual = vec![0; expected.len()];
    server.read_exact(&mut actual).await.unwrap();
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn rejects_outbound_frames_larger_than_64_kib() {
    let (client, _server) = duplex(1024);
    let (read_half, write_half) = split(client);
    let channel = FramedJsonChannel::new(BufReader::new(read_half), write_half);
    let value = json!({"payload": "x".repeat(MAX_FRAME_BYTES)});

    let error = channel.write_json(&value).await.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(
        error.to_string(),
        format!("Protocol frame exceeds {MAX_FRAME_BYTES} bytes.")
    );
}

#[tokio::test]
async fn concurrent_writes_are_serialized_as_complete_frames() {
    let (client, mut server) = duplex(32 * 1024);
    let (read_half, write_half) = split(client);
    let channel = std::sync::Arc::new(FramedJsonChannel::new(
        BufReader::new(read_half),
        write_half,
    ));

    let mut writers = Vec::new();
    for id in 0..8 {
        let channel = channel.clone();
        writers.push(tokio::spawn(async move {
            channel.write_json(&json!({"id": id, "payload": "z".repeat(64)})).await
        }));
    }
    for writer in writers {
        writer.await.unwrap().unwrap();
    }

    let mut buffer = vec![0; 8 * 128];
    let mut total = 0;
    while total < buffer.len() {
        let count = server.read(&mut buffer[total..]).await.unwrap();
        if count == 0 {
            break;
        }
        total += count;
    }
    let output = String::from_utf8(buffer[..total].to_vec()).unwrap();
    let lines: Vec<_> = output.lines().collect();
    assert_eq!(lines.len(), 8);
    for line in lines {
        let frame: serde_json::Value = serde_json::from_str(line).unwrap();
        assert!(frame["id"].as_u64().is_some());
        assert_eq!(frame["payload"], "z".repeat(64));
    }
}
