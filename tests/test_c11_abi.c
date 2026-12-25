#include "streamcore.h"

#include <assert.h>
#include <stdio.h>
#include <string.h>

int main(void) {
    assert(sc_abi_version() == SC_ABI_VERSION_PACKED);

    sc_config_t cfg;
    sc_config_default(&cfg);
    cfg.ring_cache_bytes = 256u * 1024u;
    cfg.audio_ring_frames = 1024u;
    cfg.audio_sample_rate = 48000u;
    cfg.audio_channels = 2u;
    cfg.target_latency_ms = 100u;
    cfg.low_watermark_ms = 30u;
    cfg.live_mode = 1u;

    sc_engine_t* eng = sc_engine_create(&cfg);
    assert(eng != NULL);
    assert(sc_engine_get_state(eng) == SC_FSM_IDLE);

    /* Ingest 1 IDR keyframe, 1 P-frame, 1 Audio frame. */
    const uint8_t idr_payload[128] = { 0x00, 0x00, 0x00, 0x01, 0x65, 0xAA };
    sc_chunk_desc_t desc;
    memset(&desc, 0, sizeof(desc));
    desc.pts_us = 0;
    desc.dts_us = 0;
    desc.duration_us = 33333u;
    desc.track_mask = SC_TRACK_VIDEO;
    desc.frame_type = SC_FRAME_VIDEO_I;
    desc.flags = SC_CHUNK_FLAG_KEYFRAME | SC_CHUNK_FLAG_VIDEO;

    sc_chunk_view_t v0;
    memset(&v0, 0, sizeof(v0));
    assert(sc_engine_ingest_chunk(eng, &desc, idr_payload, sizeof(idr_payload), &v0) == SC_OK);
    assert(v0.data != NULL);
    assert(v0.len == sizeof(idr_payload));
    assert(v0.gop_id == 0u);
    assert(memcmp(v0.data, idr_payload, sizeof(idr_payload)) == 0);

    /* Zero-copy retain must yield the exact same data pointer. */
    sc_chunk_view_t v0_copy;
    memset(&v0_copy, 0, sizeof(v0_copy));
    assert(sc_chunk_retain(&v0, &v0_copy) == SC_OK);
    assert(v0_copy.data == v0.data);
    assert(v0_copy.len == v0.len);

    sc_gop_info_t gop;
    assert(sc_engine_get_gop_by_id(eng, 0u, &gop) == SC_OK);
    assert(gop.ref_count == 2u);

    const uint8_t audio_payload[64] = { 0x4F, 0x70, 0x75, 0x73, 0x55 };
    desc.pts_us = 10000;
    desc.dts_us = 10000;
    desc.duration_us = 20000u;
    desc.track_mask = SC_TRACK_AUDIO;
    desc.frame_type = SC_FRAME_AUDIO;
    desc.flags = SC_CHUNK_FLAG_AUDIO;
    assert(sc_engine_ingest_chunk(eng, &desc, audio_payload, sizeof(audio_payload), NULL) == SC_OK);

    /* Per-client track filter: Audio-only returns exactly 1 chunk. */
    sc_chunk_view_t filtered[4];
    size_t count = 0;
    assert(sc_engine_get_gop_chunks(eng, 0u, SC_TRACK_AUDIO, filtered, 4u, &count) == SC_OK);
    assert(count == 1u);
    assert((filtered[0].flags & SC_CHUNK_FLAG_AUDIO) != 0u);
    assert(memcmp(filtered[0].data, audio_payload, sizeof(audio_payload)) == 0);
    sc_chunk_release(&filtered[0]);
    assert(filtered[0].data == NULL && filtered[0].internal_ref == NULL);

    sc_chunk_release(&v0_copy);
    sc_chunk_release(&v0);

    assert(sc_engine_get_gop_by_pts(eng, 15000, &gop) == SC_OK);
    assert(gop.gop_id == 0u);
    assert(gop.ref_count == 0u);

    /* Lock-free SPSC audio path. */
    const float pcm_in[8] = { 0.1f, -0.1f, 0.2f, -0.2f, 0.3f, -0.3f, 0.4f, -0.4f };
    float pcm_out[8] = { 0.0f };
    assert(sc_engine_audio_write_pcm(eng, pcm_in, 4u) == 4u);
    assert(sc_engine_audio_read_pcm(eng, pcm_out, 4u) == 4u);
    assert(memcmp(pcm_in, pcm_out, sizeof(pcm_in)) == 0);

    /* Bluetooth / hardware lip-sync latency offset (D_out = 180 ms). */
    assert(sc_engine_set_audio_output_latency_us(eng, 180000) == SC_OK);
    assert(sc_engine_get_local_video_offset_us(eng) == 180000);

    /* Exercise all 7 FSM states across the pure C11 ABI. */
    assert(sc_engine_start(eng, 0) == SC_OK);
    assert(sc_engine_get_state(eng) == SC_FSM_PREBUFFERING);

    sc_net_metrics_t m;
    memset(&m, 0, sizeof(m));
    m.buffer_level_ms = 120.0f;
    m.now_us = 50000;
    assert(sc_engine_update_network_metrics(eng, &m) == SC_OK);
    assert(sc_engine_get_state(eng) == SC_FSM_PLAY_FORWARD);

    assert(sc_engine_set_rate(eng, 3.0f) == SC_OK);
    assert(sc_engine_get_state(eng) == SC_FSM_SCRUB_FORWARD);

    assert(sc_engine_set_rate(eng, -2.0f) == SC_OK);
    assert(sc_engine_get_state(eng) == SC_FSM_SCRUB_BACKWARD);

    assert(sc_engine_set_rate(eng, 1.0f) == SC_OK);
    assert(sc_engine_get_state(eng) == SC_FSM_PLAY_FORWARD);

    m.packet_loss_rate = 0.15f;
    m.jitter_ms = 200.0f;
    m.buffer_level_ms = 20.0f;
    m.now_us = 100000;
    assert(sc_engine_update_network_metrics(eng, &m) == SC_OK);
    assert(sc_engine_get_state(eng) == SC_FSM_CONGESTION_GUARD);

    m.packet_loss_rate = 0.0f;
    m.jitter_ms = 5.0f;
    m.buffer_level_ms = 120.0f;
    m.network_restored = 1u;
    m.now_us = 250000;
    assert(sc_engine_update_network_metrics(eng, &m) == SC_OK);
    assert(sc_engine_get_state(eng) == SC_FSM_RECOVERING);

    assert(sc_engine_stop(eng, 300000) == SC_OK);
    assert(sc_engine_get_state(eng) == SC_FSM_IDLE);

    sc_telemetry_t tel;
    assert(sc_engine_get_telemetry(eng, &tel) == SC_OK);
    assert(tel.fsm_state == SC_FSM_IDLE);
    assert(tel.fsm_transitions >= 7u);
    assert(tel.audio_output_latency_us == 180000);
    assert(tel.local_video_offset_us == 180000);
    assert(tel.dropped_audio_frames == 0u);

    /* Zero-copy fan-out router via C11 ABI. */
    uint32_t cid_audio = 0u;
    uint32_t cid_av = 0u;
    assert(sc_engine_subscribe(eng, SC_TRACK_AUDIO, 0, &cid_audio) == SC_OK);
    assert(sc_engine_subscribe(eng, SC_TRACK_ALL, 0, &cid_av) == SC_OK);

    sc_chunk_view_t pub_view;
    memset(&pub_view, 0, sizeof(pub_view));
    desc.pts_us = 2000000;
    desc.dts_us = 2000000;
    desc.duration_us = 33333u;
    desc.track_mask = SC_TRACK_VIDEO;
    desc.frame_type = SC_FRAME_VIDEO_I;
    desc.flags = SC_CHUNK_FLAG_KEYFRAME | SC_CHUNK_FLAG_VIDEO;
    assert(sc_engine_publish_chunk(eng, &desc, idr_payload, sizeof(idr_payload), &pub_view) == SC_OK);

    /* Audio-only client must NOT receive video; AV client receives exact same pointer. */
    sc_chunk_view_t rx;
    memset(&rx, 0, sizeof(rx));
    assert(sc_engine_client_poll_chunk(eng, cid_audio, &rx) == SC_ERR_WOULD_BLOCK);
    assert(sc_engine_client_poll_chunk(eng, cid_av, &rx) == SC_OK);
    assert(rx.data == pub_view.data);
    sc_chunk_release(&rx);

    /* Audio frame must reach BOTH clients with zero payload duplication. */
    desc.pts_us = 2010000;
    desc.dts_us = 2010000;
    desc.duration_us = 20000u;
    desc.track_mask = SC_TRACK_AUDIO;
    desc.frame_type = SC_FRAME_AUDIO;
    desc.flags = SC_CHUNK_FLAG_AUDIO;
    assert(sc_engine_publish_chunk(eng, &desc, audio_payload, sizeof(audio_payload), NULL) == SC_OK);

    sc_chunk_view_t rx_a, rx_b;
    assert(sc_engine_client_poll_chunk(eng, cid_audio, &rx_a) == SC_OK);
    assert(sc_engine_client_poll_chunk(eng, cid_av, &rx_b) == SC_OK);
    assert(rx_a.data == rx_b.data);
    sc_chunk_release(&rx_a);
    sc_chunk_release(&rx_b);
    sc_chunk_release(&pub_view);

    sc_client_stats_t cs;
    assert(sc_engine_get_client_stats(eng, cid_av, &cs) == SC_OK);
    assert(cs.active == 1u && cs.delivered_chunks == 2u && cs.dropped_audio_frames == 0u);
    assert(sc_engine_set_client_tracks(eng, cid_av, SC_TRACK_VIDEO) == SC_OK);
    assert(sc_engine_unsubscribe(eng, cid_audio) == SC_OK);
    assert(sc_engine_unsubscribe(eng, cid_av) == SC_OK);

    sc_engine_destroy(eng);
    printf("PASS: test_c11_abi\n");
    return 0;
}
