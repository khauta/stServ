#![allow(non_upper_case_globals)]
#![allow(non_camel_case_types)]
#![allow(non_snake_case)]
#![allow(dead_code)]

include!(concat!(env!("OUT_DIR"), "/bindings.rs"));

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem;

    #[test]
    fn abi_version_matches_header() {
        let v = unsafe { sc_abi_version() };
        assert_eq!(v, SC_ABI_VERSION_PACKED);
        assert_eq!(SC_ABI_VERSION_MAJOR, 0);
        assert_eq!(SC_ABI_VERSION_MINOR, 2);
    }

    #[test]
    fn config_default_and_lifecycle() {
        unsafe {
            let mut cfg = sc_config_t::default();
            sc_config_default(&mut cfg);
            cfg.ring_cache_bytes = 64 * 1024;
            cfg.audio_ring_frames = 512;
            assert_eq!(cfg.client_queue_depth, 128);
            let eng = sc_engine_create(&cfg);
            assert!(!eng.is_null());
            assert_eq!(sc_engine_get_state(eng), SC_FSM_IDLE);
            assert!(mem::size_of::<sc_chunk_view_t>() >= mem::size_of::<*const u8>() * 3);
            sc_engine_destroy(eng);
        }
    }
}
