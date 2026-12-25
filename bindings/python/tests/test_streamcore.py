import ctypes
import struct
import threading
import unittest

import streamcore as sc


class StreamCorePythonTests(unittest.TestCase):
    def test_abi_and_zero_copy_memoryview(self):
        self.assertGreater(sc.abi_version(), 0)
        eng = sc.Engine(ring_cache_bytes=256 * 1024, audio_ring_frames=512)
        payload = bytes((i * 37 + 11) & 0xFF for i in range(1024))
        chunk = eng.ingest_chunk(
            payload,
            pts_us=0,
            frame_type=sc.SC_FRAME_VIDEO_I,
            duration_us=33333,
            track_mask=sc.SC_TRACK_VIDEO,
            flags=sc.SC_CHUNK_FLAG_KEYFRAME | sc.SC_CHUNK_FLAG_VIDEO,
        )
        self.assertTrue(chunk.is_keyframe)
        self.assertTrue(chunk.is_video)
        self.assertFalse(chunk.is_audio)
        self.assertEqual(len(chunk), len(payload))

        # Buffer Protocol zero-copy pointer check.
        mv = memoryview(chunk)
        self.assertTrue(mv.readonly)
        self.assertEqual(mv.tobytes(), payload)
        with self.assertRaises(TypeError):
            mv[0] = 0xAA

        # Zero-copy retain() returns the exact same raw memory address.
        chunk2 = chunk.retain()
        self.assertEqual(chunk2.ptr, chunk.ptr)
        self.assertEqual(memoryview(chunk2).tobytes(), payload)
        self.assertEqual(eng.get_gop_by_id(0)["ref_count"], 2)

        # Hostile lifetime test: memoryview MUST stay valid after deleting Chunk & Engine!
        del chunk
        del chunk2
        del eng
        self.assertEqual(mv.tobytes(), payload)
        mv.release()

    def test_28_subscribers_track_filtering_and_gil_release(self):
        eng = sc.Engine(ring_cache_bytes=2 * 1024 * 1024, max_clients=32, client_queue_depth=128)
        subs = []
        for i in range(28):
            mask = sc.SC_TRACK_AUDIO if i % 3 == 0 else (sc.SC_TRACK_VIDEO if i % 3 == 1 else sc.SC_TRACK_ALL)
            subs.append((mask, eng.subscribe(track_mask=mask)))

        idr = b"\x00\x00\x00\x01\x65" + b"\x55" * 512
        aud = b"Opus" + b"\xAA" * 128
        pub_v = eng.publish_chunk(idr, pts_us=0, frame_type=sc.SC_FRAME_VIDEO_I)
        pub_a = eng.publish_chunk(aud, pts_us=10000, frame_type=sc.SC_FRAME_AUDIO)

        # Concurrent GIL-released polling across all 28 subscribers.
        errors = []

        def drain(mask, sub):
            try:
                got = []
                while True:
                    c = sub.poll_chunk()
                    if c is None:
                        break
                    got.append(c)
                if mask == sc.SC_TRACK_AUDIO:
                    assert len(got) == 1 and got[0].is_audio and got[0].ptr == pub_a.ptr
                elif mask == sc.SC_TRACK_VIDEO:
                    assert len(got) == 1 and got[0].is_video and got[0].ptr == pub_v.ptr
                else:
                    # Audio-first egress guarantee!
                    assert len(got) == 2 and got[0].is_audio and got[1].is_video
                    assert got[0].ptr == pub_a.ptr and got[1].ptr == pub_v.ptr
                assert sub.stats()["dropped_audio_frames"] == 0
                sub.close()
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=drain, args=(m, s)) for m, s in subs]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])

    def test_fsm_lipsync_and_spsc_audio_pcm(self):
        eng = sc.Engine(
            ring_cache_bytes=256 * 1024,
            audio_ring_frames=512,
            audio_channels=2,
            target_latency_ms=100,
            low_watermark_ms=30,
        )
        eng.set_audio_output_latency_us(180000)
        self.assertEqual(eng.local_video_offset_us, 180000)

        samples = [0.1, -0.1, 0.2, -0.2, 0.3, -0.3, 0.4, -0.4]
        raw_in = struct.pack(f"<{len(samples)}f", *samples)
        raw_out = bytearray(len(raw_in))
        self.assertEqual(eng.write_audio_pcm(raw_in), 4)
        self.assertEqual(eng.read_audio_pcm(raw_out), 4)
        self.assertEqual(bytes(raw_out), raw_in)

        self.assertEqual(eng.fsm_state, sc.SC_FSM_IDLE)
        eng.start(0)
        self.assertEqual(eng.fsm_state, sc.SC_FSM_PREBUFFERING)
        eng.update_network_metrics(buffer_level_ms=120.0, now_us=50000)
        self.assertEqual(eng.fsm_state, sc.SC_FSM_PLAY_FORWARD)
        eng.set_rate(3.0)
        self.assertEqual(eng.fsm_state, sc.SC_FSM_SCRUB_FORWARD)
        eng.set_rate(-2.0)
        self.assertEqual(eng.fsm_state, sc.SC_FSM_SCRUB_BACKWARD)
        eng.set_rate(1.0)
        eng.update_network_metrics(packet_loss_rate=0.15, jitter_ms=200.0, buffer_level_ms=20.0, now_us=100000)
        self.assertEqual(eng.fsm_state, sc.SC_FSM_CONGESTION_GUARD)
        eng.update_network_metrics(packet_loss_rate=0.0, jitter_ms=5.0, buffer_level_ms=120.0, now_us=250000, network_restored=True)
        self.assertEqual(eng.fsm_state, sc.SC_FSM_RECOVERING)
        tel = eng.telemetry()
        self.assertEqual(tel["dropped_audio_frames"], 0)
        self.assertEqual(tel["local_video_offset_us"], 180000)

        # Read directly from the arena pointer exposed by `c.ptr` to confirm zero-copy backing.
        c = eng.ingest_chunk(b"ABCD", pts_us=0, frame_type=sc.SC_FRAME_VIDEO_I)
        self.assertEqual(ctypes.string_at(c.ptr, len(c)), b"ABCD")
        self.assertEqual(bytes(memoryview(c)), b"ABCD")


if __name__ == "__main__":
    unittest.main(verbosity=2)
