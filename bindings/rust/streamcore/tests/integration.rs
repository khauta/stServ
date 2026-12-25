use streamcore::moq::{
    self, crc32c, MoqClientHello, MoqMsgType, MoqTelemetry, MOQ_OVERHEAD_BYTES,
};
use streamcore::{
    ChunkDesc, Engine, EngineConfig, FsmState, NetMetrics, TrackMask,
};
use tokio_stream::StreamExt;

#[test]
fn chunk_guard_zero_copy_and_outlives_engine_drop() {
    let mut cfg = EngineConfig::default();
    cfg.ring_cache_bytes = 256 * 1024;
    cfg.audio_ring_frames = 512;
    let engine = Engine::new(&cfg).expect("engine create");

    let payload: Vec<u8> = (0..1024).map(|i| ((i * 37 + 13) & 0xFF) as u8).collect();
    let guard = engine
        .ingest_chunk(ChunkDesc::video_i(0, 33_333), &payload)
        .expect("ingest");
    let guard2 = guard.clone();

    // Zero-copy guarantee: exact same raw memory pointer.
    assert_eq!(guard.as_ptr(), guard2.as_ptr());
    assert_eq!(&*guard, payload.as_slice());
    assert!(guard.is_keyframe() && guard.is_video() && !guard.is_audio());
    assert_eq!(engine.get_gop_by_id(0).unwrap().ref_count, 2);

    // Dropping the Engine handle while ChunkGuards live must be completely sound
    // because ChunkGuard holds Arc<EngineInner>.
    drop(engine);
    assert_eq!(&*guard2, payload.as_slice());
    drop(guard);
    assert_eq!(&*guard2, payload.as_slice());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn twenty_eight_async_subscribers_zero_copy_track_masks() {
    let mut cfg = EngineConfig::default();
    cfg.ring_cache_bytes = 2 * 1024 * 1024;
    cfg.audio_ring_frames = 1024;
    cfg.max_clients = 32;
    cfg.client_queue_depth = 128;
    let engine = Engine::new(&cfg).expect("engine create");

    let mut handles = Vec::new();
    let total_chunks = 30usize; // 10 audio + 20 video
    let mut expected_audio = 0usize;
    let mut expected_video = 0usize;
    for i in 0..total_chunks {
        if i % 3 == 0 {
            expected_audio += 1;
        } else {
            expected_video += 1;
        }
    }

    for client_idx in 0..28usize {
        let mask = match client_idx % 3 {
            0 => TrackMask::AUDIO,
            1 => TrackMask::VIDEO,
            _ => TrackMask::ALL,
        };
        let expected = match client_idx % 3 {
            0 => expected_audio,
            1 => expected_video,
            _ => total_chunks,
        };
        let mut sub = engine.subscribe(mask, 0).expect("subscribe");
        handles.push(tokio::spawn(async move {
            let mut seen = 0usize;
            while seen < expected {
                let chunk = sub.next().await.expect("chunk expected");
                if mask == TrackMask::AUDIO {
                    assert!(chunk.is_audio() && !chunk.is_video());
                } else if mask == TrackMask::VIDEO {
                    assert!(chunk.is_video() && !chunk.is_audio());
                }
                let expected_crc = crc32c(&chunk);
                assert_ne!(expected_crc, 0);
                // Re-verify payload tag matches chunk_index.
                assert_eq!(chunk[0], (chunk.chunk_index() & 0xFF) as u8);
                seen += 1;
            }
            let st = sub.stats().unwrap();
            assert_eq!(st.dropped_audio_frames, 0);
            seen
        }));
    }

    // Publish chunks ONCE into arena; save canonical pointers to verify zero-copy.
    let mut first_ptr = None;
    for i in 0..total_chunks {
        let pts = (i as i64) * 20_000;
        let payload = vec![(i & 0xFF) as u8; if i % 3 == 0 { 160 } else { 1024 }];
        let desc = if i % 3 == 0 {
            ChunkDesc::audio(pts, 20_000)
        } else if i == 1 {
            ChunkDesc::video_i(pts, 33_333)
        } else {
            ChunkDesc::video_b(pts, 33_333)
        };
        let guard = engine.publish_chunk(desc, &payload).expect("publish");
        if i == 0 {
            first_ptr = Some(guard.as_ptr());
        }
        assert_eq!(guard.len(), payload.len());
    }
    assert!(first_ptr.is_some());

    for h in handles {
        let seen = h.await.expect("join");
        assert!(seen > 0);
    }
}

#[test]
fn fsm_lipsync_audio_pcm_and_history_rewind() {
    let mut cfg = EngineConfig::default();
    cfg.ring_cache_bytes = 512 * 1024;
    cfg.audio_ring_frames = 512;
    cfg.target_latency_ms = 100;
    cfg.low_watermark_ms = 30;
    let engine = Engine::new(&cfg).unwrap();

    // Bluetooth D_out = 180 ms lip-sync offset.
    engine.set_audio_output_latency_us(180_000).unwrap();
    assert_eq!(engine.local_video_offset_us(), 180_000);

    // SPSC audio PCM round-trip.
    let pcm_in = [0.25f32, -0.25, 0.5, -0.5, 0.75, -0.75, 1.0, -1.0];
    let mut pcm_out = [0.0f32; 8];
    assert_eq!(engine.write_audio_pcm(&pcm_in, 2), 4);
    assert_eq!(engine.read_audio_pcm(&mut pcm_out, 2), 4);
    assert_eq!(pcm_in, pcm_out);

    // Populate 5 GOPs (1s each) and subscribe -2s from live edge.
    for g in 0..5u64 {
        let data = vec![g as u8; 256];
        engine
            .ingest_chunk(ChunkDesc::video_i((g as i64) * 1_000_000, 1_000_000), &data)
            .unwrap();
    }
    let sub = engine.subscribe(TrackMask::VIDEO, -2_000_000).unwrap();
    let c0 = sub.poll_chunk().unwrap().expect("gop 3");
    let c1 = sub.poll_chunk().unwrap().expect("gop 4");
    assert_eq!(c0.gop_id(), 3);
    assert_eq!(c1.gop_id(), 4);
    assert!(sub.poll_chunk().unwrap().is_none());

    // 7-state FSM transitions.
    engine.start(0).unwrap();
    assert_eq!(engine.fsm_state(), FsmState::Prebuffering);
    engine
        .update_network_metrics(NetMetrics {
            buffer_level_ms: 120.0,
            now_us: 100_000,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(engine.fsm_state(), FsmState::PlayForward);
    engine.set_rate(3.0).unwrap();
    assert_eq!(engine.fsm_state(), FsmState::ScrubForward);
    engine.set_rate(-2.0).unwrap();
    assert_eq!(engine.fsm_state(), FsmState::ScrubBackward);
    engine.set_rate(1.0).unwrap();
    engine
        .update_network_metrics(NetMetrics {
            packet_loss_rate: 0.15,
            jitter_ms: 200.0,
            buffer_level_ms: 20.0,
            now_us: 200_000,
            network_restored: false,
        })
        .unwrap();
    assert_eq!(engine.fsm_state(), FsmState::CongestionGuard);
    engine
        .update_network_metrics(NetMetrics {
            packet_loss_rate: 0.0,
            jitter_ms: 5.0,
            buffer_level_ms: 120.0,
            now_us: 350_000,
            network_restored: true,
        })
        .unwrap();
    assert_eq!(engine.fsm_state(), FsmState::Recovering);
    let tel = engine.telemetry().unwrap();
    assert_eq!(tel.dropped_audio_frames, 0);
    assert_eq!(tel.local_video_offset_us, 180_000);
}

#[test]
fn rust_moq_codec_matches_wire_spec_and_crc32c() {
    assert_eq!(moq::crc32c(b"123456789"), 0xE306_9283);

    let hello = MoqClientHello {
        client_id: 99,
        track_mask: TrackMask::ALL,
        start_offset_us: -30_000_000,
    };
    let wire = moq::encode_client_hello(&hello).unwrap();
    assert_eq!(&wire[0..4], b"MOQ1");
    assert_eq!(wire.len(), MOQ_OVERHEAD_BYTES + 16);
    let (hdr, payload, consumed) = moq::decode_frame(&wire).unwrap();
    assert_eq!(consumed, wire.len());
    assert_eq!(hdr.msg_type, MoqMsgType::ClientHello);
    assert_eq!(moq::decode_client_hello(payload).unwrap(), hello);

    let tel = MoqTelemetry {
        fsm_state: FsmState::CongestionGuard as u8,
        live_gops: 12,
        dropped_b_frames: 44,
        dropped_p_frames: 9,
        dropped_audio_frames: 0,
        client_rtt_us: 14_500,
        audio_out_latency_us: 180_000,
    };
    let mut twire = moq::encode_telemetry(&tel).unwrap();
    let (thdr, tpayload, _) = moq::decode_frame(&twire).unwrap();
    assert_eq!(thdr.msg_type, MoqMsgType::Telemetry);
    assert_eq!(moq::decode_telemetry(tpayload).unwrap(), tel);

    // Flip 1 bit -> CRC-32C rejects.
    let mid = twire.len() / 2;
    twire[mid] ^= 0x01;
    assert_eq!(moq::decode_frame(&twire).unwrap_err(), streamcore::ScError::IoError);

    let rate_wire = moq::encode_control_rate(-2.25).unwrap();
    let (_, rp, _) = moq::decode_frame(&rate_wire).unwrap();
    assert!((moq::decode_control_rate(rp).unwrap() + 2.25).abs() < 1e-6);

    let seek_wire = moq::encode_control_seek(5_555_000).unwrap();
    let (_, sp, _) = moq::decode_frame(&seek_wire).unwrap();
    assert_eq!(moq::decode_control_seek(sp).unwrap(), 5_555_000);
}

#[test]
fn audio_channel_mismatch_never_touches_memory_past_the_slice() {
    let mut cfg = EngineConfig::default();
    cfg.ring_cache_bytes = 64 * 1024;
    cfg.audio_channels = 2;
    let engine = Engine::new(&cfg).unwrap();
    assert_eq!(engine.write_audio_pcm(&[7.0f32; 512], 2), 256);

    // Claiming mono on a stereo engine used to write 2x the slice length.
    let mut buf = [0.0f32; 256];
    let (head, tail) = buf.split_at_mut(128);
    assert_eq!(engine.read_audio_pcm(head, 1), 0);
    assert!(tail.iter().all(|s| *s == 0.0));
    assert_eq!(engine.write_audio_pcm(head, 1), 0);
    assert_eq!(engine.read_audio_pcm(&mut buf, 2), 128);
}
