//! Ownership model of the C ABI, checked by Miri:
//!
//!     cargo +nightly miri test -p streamcore --test miri_ownership
//!
//! Miri cannot execute the C++ engine, so this file supplies Rust definitions of
//! the few `sc_*` symbols it needs. Chunks point INTO the engine allocation, as in
//! the real arena: if a `ChunkGuard` outlived the engine, or released twice, Miri
//! would report a use-after-free. This checks the wrapper, not the C++ code, which
//! is covered by ASan, TSan and UBSan.
#![cfg(miri)]

use std::sync::atomic::{AtomicUsize, Ordering};

use streamcore::{ChunkDesc, Engine, EngineConfig, TrackMask};
use streamcore_sys as sys;

struct FakeEngine {
    payload: Vec<u8>,
    refs: AtomicUsize,
}

fn as_fake(eng: *const sys::sc_engine_t) -> *const FakeEngine {
    eng.cast()
}

unsafe fn fill(fake: *const FakeEngine, out: *mut sys::sc_chunk_view_t) {
    (*fake).refs.fetch_add(1, Ordering::Relaxed);
    let mut view = sys::sc_chunk_view_t::default();
    view.data = (*fake).payload.as_ptr();
    view.len = (*fake).payload.len();
    view.internal_ref = fake.cast_mut().cast();
    out.write(view);
}

#[no_mangle]
unsafe extern "C" fn sc_config_default(cfg: *mut sys::sc_config_t) {
    cfg.write(sys::sc_config_t::default());
}

#[no_mangle]
extern "C" fn sc_engine_create(_cfg: *const sys::sc_config_t) -> *mut sys::sc_engine_t {
    Box::into_raw(Box::new(FakeEngine {
        payload: (0..64).collect(),
        refs: AtomicUsize::new(0),
    }))
    .cast()
}

#[no_mangle]
unsafe extern "C" fn sc_engine_destroy(eng: *mut sys::sc_engine_t) {
    let fake = Box::from_raw(eng.cast::<FakeEngine>());
    assert_eq!(fake.refs.load(Ordering::Acquire), 0, "chunk outlived engine");
}

#[no_mangle]
unsafe extern "C" fn sc_engine_publish_chunk(
    eng: *mut sys::sc_engine_t,
    _desc: *const sys::sc_chunk_desc_t,
    _data: *const u8,
    _len: usize,
    out: *mut sys::sc_chunk_view_t,
) -> i32 {
    fill(as_fake(eng), out);
    0
}

#[no_mangle]
unsafe extern "C" fn sc_chunk_retain(
    src: *const sys::sc_chunk_view_t,
    out: *mut sys::sc_chunk_view_t,
) -> i32 {
    fill((*src).internal_ref.cast(), out);
    0
}

#[no_mangle]
unsafe extern "C" fn sc_chunk_release(view: *mut sys::sc_chunk_view_t) {
    let fake: *const FakeEngine = (*view).internal_ref.cast();
    if !fake.is_null() {
        assert_ne!((*fake).refs.fetch_sub(1, Ordering::Release), 0, "double release");
    }
    (*view).internal_ref = std::ptr::null_mut();
}

#[no_mangle]
unsafe extern "C" fn sc_engine_subscribe(
    _eng: *mut sys::sc_engine_t,
    _mask: u32,
    _offset: i64,
    id: *mut u32,
) -> i32 {
    id.write(0);
    0
}

#[no_mangle]
unsafe extern "C" fn sc_engine_unsubscribe(eng: *mut sys::sc_engine_t, _id: u32) -> i32 {
    // Reading through the handle proves the engine is still allocated.
    let _ = (*as_fake(eng)).payload.len();
    0
}

#[no_mangle]
unsafe extern "C" fn sc_engine_client_poll_chunk(
    eng: *mut sys::sc_engine_t,
    _id: u32,
    out: *mut sys::sc_chunk_view_t,
) -> i32 {
    fill(as_fake(eng), out);
    0
}

fn engine() -> Engine {
    Engine::new(&EngineConfig::default()).unwrap()
}

#[test]
fn chunk_guard_keeps_engine_alive() {
    let eng = engine();
    let guard = eng.publish_chunk(ChunkDesc::audio(0, 0), &[1, 2, 3]).unwrap();
    drop(eng);
    let copy = guard.clone();
    drop(guard);
    assert_eq!(copy.iter().map(|b| u32::from(*b)).sum::<u32>(), (0..64).sum());
}

#[test]
fn chunk_guard_crosses_threads_after_engine_handle_is_dropped() {
    let eng = engine();
    let guard = eng.publish_chunk(ChunkDesc::audio(0, 0), &[]).unwrap();
    let copy = guard.clone();
    drop(eng);
    let t = std::thread::spawn(move || copy[63]);
    assert_eq!(guard[63], 63);
    drop(guard);
    assert_eq!(t.join().unwrap(), 63);
}

#[test]
fn subscription_and_its_chunks_keep_engine_alive() {
    let eng = engine();
    let sub = eng.subscribe(TrackMask::ALL, 0).unwrap();
    drop(eng);
    let chunk = sub.poll_chunk().unwrap().unwrap();
    drop(sub);
    assert_eq!(chunk.len(), 64);
}
