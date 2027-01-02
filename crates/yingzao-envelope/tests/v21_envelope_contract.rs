use yingzao_envelope::{
    Envelope, EnvelopeCodec, EnvelopeError, EnvelopeFrameDecoder, EnvelopeHeader, EnvelopeKind,
    HookKind, TerminalStatus, MAX_SAFE_JS_INT,
};

#[test]
fn encodes_exact_big_endian_frame_with_raw_binary_body_and_zero_base64() {
    let codec = EnvelopeCodec::default();
    let raw_resume_blob = vec![0x00, 0xff, 0xfe, 0x80, 0x01, 0x7f, 0xaa];

    let mut header = EnvelopeHeader::new(EnvelopeKind::ResumeUpdated, "sess-1", 1_798_878_000_000);
    header.boot_epoch = Some(3);
    header.seq = Some(7);

    let env = Envelope::new(header, raw_resume_blob.clone());
    let wire = codec.encode(&env).expect("encode must succeed");

    let remaining = u32::from_be_bytes([wire[0], wire[1], wire[2], wire[3]]) as usize;
    let header_len = u32::from_be_bytes([wire[4], wire[5], wire[6], wire[7]]) as usize;

    assert_eq!(remaining, 4 + header_len + raw_resume_blob.len());
    assert_eq!(wire.len(), 4 + remaining);
    assert_eq!(&wire[8 + header_len..], raw_resume_blob.as_slice());

    let decoded = codec
        .decode_single_frame(&wire)
        .expect("decode must succeed");
    assert_eq!(decoded, env);
}

#[test]
fn streaming_decoder_handles_one_byte_chunks_and_fast_fails_bad_header_len() {
    let codec = EnvelopeCodec::default();

    let mut h1 = EnvelopeHeader::new(EnvelopeKind::EvtLive, "sess-1", 1000);
    h1.event_type = Some("text.delta".to_string());
    h1.boot_epoch = Some(1);
    h1.seq = Some(4);
    h1.live_no = Some(12);
    let f1 = codec
        .encode(&Envelope::new(h1, b"hel".to_vec()))
        .expect("f1 encode");

    let mut h2 = EnvelopeHeader::new(EnvelopeKind::TurnEnded, "sess-1", 1001);
    h2.turn_id = Some("turn-1".to_string());
    h2.exec_id = Some("exec-1".to_string());
    h2.req_id = Some("req-1".to_string());
    h2.boot_epoch = Some(1);
    h2.seq = Some(5);
    h2.terminal = Some(TerminalStatus::Completed);
    h2.bg_open = Some(true);
    let f2 = codec
        .encode(&Envelope::new(h2, Vec::new()))
        .expect("f2 encode");

    let mut combined = Vec::new();
    combined.extend_from_slice(&f1);
    combined.extend_from_slice(&f2);

    let mut decoder = EnvelopeFrameDecoder::default();
    let mut decoded = Vec::new();
    for b in &combined {
        decoded.extend(decoder.add_chunk(&[*b]).expect("1-byte chunk decode"));
    }
    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded[0].header.kind, EnvelopeKind::EvtLive);
    assert_eq!(decoded[0].header.live_no, Some(12));
    assert_eq!(decoded[0].body, b"hel");
    assert_eq!(decoded[1].header.kind, EnvelopeKind::TurnEnded);
    assert_eq!(decoded[1].header.bg_open, Some(true));
    assert_eq!(decoder.buffered_bytes(), 0);

    // Fast-fail after just 8 prefix bytes when header_len > max_header_bytes.
    let mut fast_fail = EnvelopeFrameDecoder::new(4096, 64);
    let mut bad8 = [0u8; 8];
    bad8[0..4].copy_from_slice(&1000u32.to_be_bytes());
    bad8[4..8].copy_from_slice(&128u32.to_be_bytes());
    assert!(matches!(
        fast_fail.add_chunk(&bad8),
        Err(EnvelopeError::TooLarge { .. })
    ));
    assert!(fast_fail.is_poisoned());
    assert!(fast_fail.add_chunk(&[0, 0, 0, 8]).is_err());
}

#[test]
fn enforces_js_safe_int_ceiling_hook_resolve_and_per_kind_invariants() {
    let mut ok_ack = EnvelopeHeader::new(EnvelopeKind::EngineAck, "sess-1", MAX_SAFE_JS_INT as i64);
    ok_ack.boot_epoch = Some(MAX_SAFE_JS_INT);
    ok_ack.ack_seq = Some(MAX_SAFE_JS_INT);
    assert!(ok_ack.validate().is_ok());

    let mut overflow = ok_ack.clone();
    overflow.boot_epoch = Some(MAX_SAFE_JS_INT + 1);
    assert!(overflow.validate().is_err());

    // hook.resolve missing hook_id/hook_kind/exec_id MUST fail.
    let mut bad_resolve = EnvelopeHeader::new(EnvelopeKind::Cmd, "sess-1", 1000);
    bad_resolve.event_type = Some("hook.resolve".to_string());
    bad_resolve.req_id = Some("req-1".to_string());
    assert!(bad_resolve.validate().is_err());

    // Complete hook.resolve passes.
    bad_resolve.hook_id = Some("hook-1".to_string());
    bad_resolve.hook_kind = Some(HookKind::Approval);
    bad_resolve.exec_id = Some("exec-1".to_string());
    assert!(bad_resolve.validate().is_ok());

    // Non-hook cmd carrying hook_id MUST fail.
    let mut smuggled = EnvelopeHeader::new(EnvelopeKind::Cmd, "sess-1", 1000);
    smuggled.event_type = Some("prompt.send".to_string());
    smuggled.req_id = Some("req-2".to_string());
    smuggled.hook_id = Some("hook-1".to_string());
    assert!(smuggled.validate().is_err());
}

fn raw_frame(header_json: &str) -> Vec<u8> {
    let hb = header_json.as_bytes();
    let remaining = (4 + hb.len()) as u32;
    let hlen = hb.len() as u32;
    let mut out = Vec::with_capacity(8 + hb.len());
    out.extend_from_slice(&remaining.to_be_bytes());
    out.extend_from_slice(&hlen.to_be_bytes());
    out.extend_from_slice(hb);
    out
}

#[test]
fn rejects_json_array_object_tagged_enum_and_unknown_fields_and_poisons_decoder() {
    let malformed_headers = [
        // Positional JSON array that Serde's default derive would otherwise accept.
        r#"[1,"cmd","prompt.send","r1",null,null,"s1",null,null,null,null,null,null,null,null,null,null,null,null,null,null,null,1000]"#,
        // Externally-tagged unit enum object that Serde's default derive would accept.
        r#"{"v":1,"kind":{"engine.ack":null},"session_id":"s1","boot_epoch":1,"ack_seq":1,"ts_ms":1000}"#,
        // Unknown top-level header key.
        r#"{"v":1,"kind":"engine.ack","session_id":"s1","boot_epoch":1,"ack_seq":1,"ts_ms":1000,"extra":1}"#,
    ];

    for bad_json in malformed_headers {
        let mut decoder = EnvelopeFrameDecoder::default();
        let frame = raw_frame(bad_json);
        assert!(
            matches!(decoder.add_chunk(&frame), Err(EnvelopeError::Format(_))),
            "expected Format error for {bad_json}"
        );
        assert!(
            decoder.is_poisoned(),
            "decoder must be poisoned for {bad_json}"
        );
    }
}
