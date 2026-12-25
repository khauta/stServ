/* Pure C11 CPython extension wrapping abi/streamcore.h with:
 *   - True zero-copy Python Buffer Protocol (`memoryview(chunk)`)
 *   - Safe lifetime retention (`memoryview` -> `Chunk` -> `Engine`)
 *   - GIL release (`Py_BEGIN_ALLOW_THREADS` / `Py_END_ALLOW_THREADS`) on all
 *     C++ arena, router, FSM, and audio operations.
 */
#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include "streamcore.h"

#include <stdint.h>
#include <string.h>

typedef struct {
    PyObject_HEAD
    sc_engine_t* handle;
    uint32_t audio_channels;
} EngineObject;

typedef struct {
    PyObject_HEAD
    sc_chunk_view_t view;
    PyObject* owner; /* Strong ref to EngineObject preventing arena teardown. */
    Py_ssize_t export_count;
} ChunkObject;

typedef struct {
    PyObject_HEAD
    PyObject* owner; /* Strong ref to EngineObject. */
    sc_engine_t* handle;
    uint32_t client_id;
    int active;
} SubscriptionObject;

static PyTypeObject EngineType;
static PyTypeObject ChunkType;
static PyTypeObject SubscriptionType;

static void set_error_from_code(int rc) {
    switch (rc) {
        case SC_ERR_INVALID_ARG:
            PyErr_SetString(PyExc_ValueError, "streamcore: invalid argument");
            break;
        case SC_ERR_NO_MEMORY:
            PyErr_NoMemory();
            break;
        case SC_ERR_ARENA_FULL:
            PyErr_SetString(PyExc_OverflowError, "streamcore: GOP ring arena full");
            break;
        case SC_ERR_ARENA_PINNED:
            PyErr_SetString(PyExc_BlockingIOError, "streamcore: arena region pinned by active ChunkRefs");
            break;
        case SC_ERR_NOT_FOUND:
            PyErr_SetString(PyExc_KeyError, "streamcore: not found");
            break;
        case SC_ERR_WOULD_BLOCK:
            PyErr_SetString(PyExc_BlockingIOError, "streamcore: would block");
            break;
        case SC_ERR_INVALID_STATE:
            PyErr_SetString(PyExc_RuntimeError, "streamcore: invalid state");
            break;
        default:
            PyErr_Format(PyExc_RuntimeError, "streamcore: error code %d", rc);
            break;
    }
}

static PyObject* make_chunk_object(sc_chunk_view_t view, PyObject* owner) {
    ChunkObject* obj = (ChunkObject*)ChunkType.tp_alloc(&ChunkType, 0);
    if (!obj) {
        sc_chunk_release(&view);
        return NULL;
    }
    obj->view = view;
    Py_INCREF(owner);
    obj->owner = owner;
    obj->export_count = 0;
    return (PyObject*)obj;
}

static PyObject* gop_info_to_dict(const sc_gop_info_t* g) {
    return Py_BuildValue(
        "{s:K,s:L,s:L,s:K,s:K,s:K,s:L,s:K,s:K,s:I,s:O}",
        "gop_id", (unsigned long long)g->gop_id,
        "start_pts_us", (long long)g->start_pts_us,
        "end_pts_us", (long long)g->end_pts_us,
        "byte_offset", (unsigned long long)g->byte_offset,
        "byte_length", (unsigned long long)g->byte_length,
        "audio_sync_offset", (unsigned long long)g->audio_sync_offset,
        "audio_sync_pts_us", (long long)g->audio_sync_pts_us,
        "first_chunk_index", (unsigned long long)g->first_chunk_index,
        "chunk_count", (unsigned long long)g->chunk_count,
        "ref_count", (unsigned int)g->ref_count,
        "spilled", g->spilled ? Py_True : Py_False
    );
}

/* --------------------------------------------------------------------------
 * ChunkObject (Zero-Copy Python Buffer Protocol)
 * -------------------------------------------------------------------------- */
static void Chunk_dealloc(ChunkObject* self) {
    if (self->view.internal_ref != NULL) {
        Py_BEGIN_ALLOW_THREADS
        sc_chunk_release(&self->view);
        Py_END_ALLOW_THREADS
    }
    Py_XDECREF(self->owner);
    Py_TYPE(self)->tp_free((PyObject*)self);
}

static int Chunk_getbuffer(ChunkObject* self, Py_buffer* view, int flags) {
    if (self->view.internal_ref == NULL) {
        PyErr_SetString(PyExc_ValueError, "chunk has already been released");
        return -1;
    }
    if ((flags & PyBUF_WRITABLE) == PyBUF_WRITABLE) {
        PyErr_SetString(PyExc_BufferError, "StreamCore chunks are strictly immutable");
        return -1;
    }
    int rc = PyBuffer_FillInfo(
        view,
        (PyObject*)self,
        (void*)self->view.data,
        (Py_ssize_t)self->view.len,
        1, /* readonly */
        flags
    );
    if (rc == 0) {
        self->export_count++;
    }
    return rc;
}

static void Chunk_releasebuffer(ChunkObject* self, Py_buffer* view) {
    (void)view;
    if (self->export_count > 0) {
        self->export_count--;
    }
}

static Py_ssize_t Chunk_len(ChunkObject* self) {
    return (Py_ssize_t)self->view.len;
}

static PyObject* Chunk_retain(ChunkObject* self, PyObject* Py_UNUSED(ignored)) {
    sc_chunk_view_t copy;
    memset(&copy, 0, sizeof(copy));
    int rc;
    Py_BEGIN_ALLOW_THREADS
    rc = sc_chunk_retain(&self->view, &copy);
    Py_END_ALLOW_THREADS
    if (rc != SC_OK) {
        set_error_from_code(rc);
        return NULL;
    }
    return make_chunk_object(copy, self->owner);
}

static PyObject* Chunk_get_ptr(ChunkObject* self, void* Py_UNUSED(c)) {
    return PyLong_FromUnsignedLongLong((unsigned long long)(uintptr_t)self->view.data);
}
static PyObject* Chunk_get_pts(ChunkObject* self, void* Py_UNUSED(c)) {
    return PyLong_FromLongLong((long long)self->view.pts_us);
}
static PyObject* Chunk_get_dts(ChunkObject* self, void* Py_UNUSED(c)) {
    return PyLong_FromLongLong((long long)self->view.dts_us);
}
static PyObject* Chunk_get_gop_id(ChunkObject* self, void* Py_UNUSED(c)) {
    return PyLong_FromUnsignedLongLong((unsigned long long)self->view.gop_id);
}
static PyObject* Chunk_get_index(ChunkObject* self, void* Py_UNUSED(c)) {
    return PyLong_FromUnsignedLongLong((unsigned long long)self->view.chunk_index);
}
static PyObject* Chunk_get_duration(ChunkObject* self, void* Py_UNUSED(c)) {
    return PyLong_FromUnsignedLong((unsigned long)self->view.duration_us);
}
static PyObject* Chunk_get_flags(ChunkObject* self, void* Py_UNUSED(c)) {
    return PyLong_FromUnsignedLong((unsigned long)self->view.flags);
}
static PyObject* Chunk_is_keyframe(ChunkObject* self, void* Py_UNUSED(c)) {
    return PyBool_FromLong((self->view.flags & SC_CHUNK_FLAG_KEYFRAME) != 0u);
}
static PyObject* Chunk_is_audio(ChunkObject* self, void* Py_UNUSED(c)) {
    return PyBool_FromLong((self->view.flags & SC_CHUNK_FLAG_AUDIO) != 0u);
}
static PyObject* Chunk_is_video(ChunkObject* self, void* Py_UNUSED(c)) {
    return PyBool_FromLong((self->view.flags & SC_CHUNK_FLAG_VIDEO) != 0u);
}
static PyObject* Chunk_is_mmap(ChunkObject* self, void* Py_UNUSED(c)) {
    return PyBool_FromLong((self->view.flags & SC_CHUNK_FLAG_MMAP_BACKED) != 0u);
}

static PyBufferProcs Chunk_as_buffer = {
    (getbufferproc)Chunk_getbuffer,
    (releasebufferproc)Chunk_releasebuffer
};

static PySequenceMethods Chunk_as_sequence = {
    (lenfunc)Chunk_len,
    NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
};

static PyMethodDef Chunk_methods[] = {
    {"retain", (PyCFunction)Chunk_retain, METH_NOARGS, "Return a zero-copy retained Chunk handle."},
    {NULL, NULL, 0, NULL}
};

static PyGetSetDef Chunk_getset[] = {
    {"ptr", (getter)Chunk_get_ptr, NULL, "Raw immutable payload address", NULL},
    {"pts_us", (getter)Chunk_get_pts, NULL, "Presentation timestamp (us)", NULL},
    {"dts_us", (getter)Chunk_get_dts, NULL, "Decode timestamp (us)", NULL},
    {"gop_id", (getter)Chunk_get_gop_id, NULL, "GOP ID", NULL},
    {"chunk_index", (getter)Chunk_get_index, NULL, "Monotonic chunk index", NULL},
    {"duration_us", (getter)Chunk_get_duration, NULL, "Duration (us)", NULL},
    {"flags", (getter)Chunk_get_flags, NULL, "Chunk flags bitmask", NULL},
    {"is_keyframe", (getter)Chunk_is_keyframe, NULL, "True if IDR keyframe", NULL},
    {"is_audio", (getter)Chunk_is_audio, NULL, "True if audio chunk", NULL},
    {"is_video", (getter)Chunk_is_video, NULL, "True if video chunk", NULL},
    {"is_mmap_backed", (getter)Chunk_is_mmap, NULL, "True if residing in mmap spillover", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyTypeObject ChunkType = {
    PyVarObject_HEAD_INIT(NULL, 0)
    .tp_name = "streamcore.Chunk",
    .tp_basicsize = sizeof(ChunkObject),
    .tp_flags = Py_TPFLAGS_DEFAULT,
    .tp_doc = "Zero-copy immutable chunk exposing the Python Buffer Protocol (memoryview).",
    .tp_dealloc = (destructor)Chunk_dealloc,
    .tp_as_sequence = &Chunk_as_sequence,
    .tp_as_buffer = &Chunk_as_buffer,
    .tp_methods = Chunk_methods,
    .tp_getset = Chunk_getset,
};

/* --------------------------------------------------------------------------
 * SubscriptionObject
 * -------------------------------------------------------------------------- */
static void Subscription_close_internal(SubscriptionObject* self) {
    if (self->active && self->handle != NULL) {
        self->active = 0;
        Py_BEGIN_ALLOW_THREADS
        (void)sc_engine_unsubscribe(self->handle, self->client_id);
        Py_END_ALLOW_THREADS
    }
}

static void Subscription_dealloc(SubscriptionObject* self) {
    Subscription_close_internal(self);
    Py_XDECREF(self->owner);
    Py_TYPE(self)->tp_free((PyObject*)self);
}

static PyObject* Subscription_poll_chunk(SubscriptionObject* self, PyObject* Py_UNUSED(ignored)) {
    if (!self->active) {
        PyErr_SetString(PyExc_RuntimeError, "subscription is closed");
        return NULL;
    }
    sc_chunk_view_t view;
    memset(&view, 0, sizeof(view));
    int rc;
    Py_BEGIN_ALLOW_THREADS
    rc = sc_engine_client_poll_chunk(self->handle, self->client_id, &view);
    Py_END_ALLOW_THREADS
    if (rc == SC_ERR_WOULD_BLOCK) {
        Py_RETURN_NONE;
    }
    if (rc != SC_OK) {
        set_error_from_code(rc);
        return NULL;
    }
    return make_chunk_object(view, self->owner);
}

static PyObject* Subscription_set_tracks(SubscriptionObject* self, PyObject* arg) {
    if (!self->active) {
        PyErr_SetString(PyExc_RuntimeError, "subscription is closed");
        return NULL;
    }
    unsigned long mask = PyLong_AsUnsignedLong(arg);
    if (PyErr_Occurred()) {
        return NULL;
    }
    int rc;
    Py_BEGIN_ALLOW_THREADS
    rc = sc_engine_set_client_tracks(self->handle, self->client_id, (uint32_t)mask);
    Py_END_ALLOW_THREADS
    if (rc != SC_OK) {
        set_error_from_code(rc);
        return NULL;
    }
    Py_RETURN_NONE;
}

static PyObject* Subscription_stats(SubscriptionObject* self, PyObject* Py_UNUSED(ignored)) {
    sc_client_stats_t cs;
    memset(&cs, 0, sizeof(cs));
    int rc;
    Py_BEGIN_ALLOW_THREADS
    rc = sc_engine_get_client_stats(self->handle, self->client_id, &cs);
    Py_END_ALLOW_THREADS
    if (rc != SC_OK) {
        set_error_from_code(rc);
        return NULL;
    }
    return Py_BuildValue(
        "{s:I,s:I,s:I,s:I,s:K,s:K,s:K,s:K,s:K,s:O}",
        "client_id", (unsigned int)cs.client_id,
        "track_mask", (unsigned int)cs.track_mask,
        "queue_depth_audio", (unsigned int)cs.queue_depth_audio,
        "queue_depth_video", (unsigned int)cs.queue_depth_video,
        "delivered_chunks", (unsigned long long)cs.delivered_chunks,
        "delivered_bytes", (unsigned long long)cs.delivered_bytes,
        "dropped_b_frames", (unsigned long long)cs.dropped_b_frames,
        "dropped_p_frames", (unsigned long long)cs.dropped_p_frames,
        "dropped_audio_frames", (unsigned long long)cs.dropped_audio_frames,
        "active", cs.active ? Py_True : Py_False
    );
}

static PyObject* Subscription_close(SubscriptionObject* self, PyObject* Py_UNUSED(ignored)) {
    Subscription_close_internal(self);
    Py_RETURN_NONE;
}

static PyObject* Subscription_enter(SubscriptionObject* self, PyObject* Py_UNUSED(ignored)) {
    Py_INCREF(self);
    return (PyObject*)self;
}

static PyObject* Subscription_exit(SubscriptionObject* self, PyObject* Py_UNUSED(args)) {
    Subscription_close_internal(self);
    Py_RETURN_FALSE;
}

static PyObject* Subscription_get_client_id(SubscriptionObject* self, void* Py_UNUSED(c)) {
    return PyLong_FromUnsignedLong((unsigned long)self->client_id);
}

static PyMethodDef Subscription_methods[] = {
    {"poll_chunk", (PyCFunction)Subscription_poll_chunk, METH_NOARGS, "Poll next zero-copy Chunk (Audio before Video)."},
    {"set_tracks", (PyCFunction)Subscription_set_tracks, METH_O, "Update client track mask."},
    {"stats", (PyCFunction)Subscription_stats, METH_NOARGS, "Return per-client router stats dict."},
    {"close", (PyCFunction)Subscription_close, METH_NOARGS, "Unsubscribe immediately."},
    {"__enter__", (PyCFunction)Subscription_enter, METH_NOARGS, "Context manager enter."},
    {"__exit__", (PyCFunction)Subscription_exit, METH_VARARGS, "Context manager exit."},
    {NULL, NULL, 0, NULL}
};

static PyGetSetDef Subscription_getset[] = {
    {"client_id", (getter)Subscription_get_client_id, NULL, "Router client ID", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyTypeObject SubscriptionType = {
    PyVarObject_HEAD_INIT(NULL, 0)
    .tp_name = "streamcore.Subscription",
    .tp_basicsize = sizeof(SubscriptionObject),
    .tp_flags = Py_TPFLAGS_DEFAULT,
    .tp_doc = "Zero-copy fan-out router subscription.",
    .tp_dealloc = (destructor)Subscription_dealloc,
    .tp_methods = Subscription_methods,
    .tp_getset = Subscription_getset,
};

/* --------------------------------------------------------------------------
 * EngineObject
 * -------------------------------------------------------------------------- */
static void Engine_dealloc(EngineObject* self) {
    if (self->handle != NULL) {
        Py_BEGIN_ALLOW_THREADS
        sc_engine_destroy(self->handle);
        Py_END_ALLOW_THREADS
        self->handle = NULL;
    }
    Py_TYPE(self)->tp_free((PyObject*)self);
}

static int Engine_init(EngineObject* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        "ring_cache_bytes", "audio_ring_frames", "audio_sample_rate", "audio_channels",
        "max_clients", "client_queue_depth", "target_latency_ms", "low_watermark_ms",
        "live_mode", NULL
    };
    sc_config_t cfg;
    sc_config_default(&cfg);
    int live_mode = cfg.live_mode;

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|nnIIIIIIp", kwlist,
            &cfg.ring_cache_bytes, &cfg.audio_ring_frames,
            &cfg.audio_sample_rate, &cfg.audio_channels,
            &cfg.max_clients, &cfg.client_queue_depth,
            &cfg.target_latency_ms, &cfg.low_watermark_ms,
            &live_mode)) {
        return -1;
    }
    cfg.live_mode = (uint8_t)(live_mode ? 1 : 0);

    sc_engine_t* handle = NULL;
    Py_BEGIN_ALLOW_THREADS
    handle = sc_engine_create(&cfg);
    Py_END_ALLOW_THREADS
    if (!handle) {
        PyErr_SetString(PyExc_RuntimeError, "sc_engine_create failed");
        return -1;
    }
    self->handle = handle;
    self->audio_channels = cfg.audio_channels;
    return 0;
}

static PyObject* engine_push_impl(EngineObject* self, PyObject* args, PyObject* kwds, int publish) {
    static char* kwlist[] = { "data", "pts_us", "frame_type", "duration_us", "track_mask", "flags", "dts_us", NULL };
    Py_buffer data_buf;
    long long pts_us = 0;
    unsigned int frame_type = SC_FRAME_VIDEO_I;
    unsigned int duration_us = 33333u;
    unsigned int track_mask = 0u;
    unsigned int flags = 0u;
    PyObject* dts_obj = Py_None;

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "y*L|IIIIO", kwlist,
            &data_buf, &pts_us, &frame_type, &duration_us, &track_mask, &flags, &dts_obj)) {
        return NULL;
    }

    sc_chunk_desc_t desc;
    memset(&desc, 0, sizeof(desc));
    desc.pts_us = (int64_t)pts_us;
    desc.dts_us = (dts_obj == Py_None) ? (int64_t)pts_us : (int64_t)PyLong_AsLongLong(dts_obj);
    if (PyErr_Occurred()) {
        PyBuffer_Release(&data_buf);
        return NULL;
    }
    desc.duration_us = duration_us;
    desc.frame_type = frame_type;
    desc.track_mask = track_mask;
    desc.flags = flags;

    sc_chunk_view_t view;
    memset(&view, 0, sizeof(view));
    int rc;
    Py_BEGIN_ALLOW_THREADS
    if (publish) {
        rc = sc_engine_publish_chunk(self->handle, &desc, (const uint8_t*)data_buf.buf, (size_t)data_buf.len, &view);
    } else {
        rc = sc_engine_ingest_chunk(self->handle, &desc, (const uint8_t*)data_buf.buf, (size_t)data_buf.len, &view);
    }
    Py_END_ALLOW_THREADS
    PyBuffer_Release(&data_buf);

    if (rc != SC_OK) {
        set_error_from_code(rc);
        return NULL;
    }
    return make_chunk_object(view, (PyObject*)self);
}

static PyObject* Engine_ingest_chunk(EngineObject* self, PyObject* args, PyObject* kwds) {
    return engine_push_impl(self, args, kwds, 0);
}

static PyObject* Engine_publish_chunk(EngineObject* self, PyObject* args, PyObject* kwds) {
    return engine_push_impl(self, args, kwds, 1);
}

static PyObject* Engine_subscribe(EngineObject* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = { "track_mask", "start_offset_us", NULL };
    unsigned int track_mask = SC_TRACK_ALL;
    long long start_offset_us = 0;
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|IL", kwlist, &track_mask, &start_offset_us)) {
        return NULL;
    }
    uint32_t cid = 0;
    int rc;
    Py_BEGIN_ALLOW_THREADS
    rc = sc_engine_subscribe(self->handle, track_mask, (int64_t)start_offset_us, &cid);
    Py_END_ALLOW_THREADS
    if (rc != SC_OK) {
        set_error_from_code(rc);
        return NULL;
    }
    SubscriptionObject* sub = (SubscriptionObject*)SubscriptionType.tp_alloc(&SubscriptionType, 0);
    if (!sub) {
        sc_engine_unsubscribe(self->handle, cid);
        return NULL;
    }
    Py_INCREF(self);
    sub->owner = (PyObject*)self;
    sub->handle = self->handle;
    sub->client_id = cid;
    sub->active = 1;
    return (PyObject*)sub;
}

static PyObject* Engine_get_gop_by_id(EngineObject* self, PyObject* arg) {
    unsigned long long gop_id = PyLong_AsUnsignedLongLong(arg);
    if (PyErr_Occurred()) return NULL;
    sc_gop_info_t g;
    int rc;
    Py_BEGIN_ALLOW_THREADS
    rc = sc_engine_get_gop_by_id(self->handle, (uint64_t)gop_id, &g);
    Py_END_ALLOW_THREADS
    if (rc != SC_OK) {
        set_error_from_code(rc);
        return NULL;
    }
    return gop_info_to_dict(&g);
}

static PyObject* Engine_get_gop_by_pts(EngineObject* self, PyObject* arg) {
    long long pts = PyLong_AsLongLong(arg);
    if (PyErr_Occurred()) return NULL;
    sc_gop_info_t g;
    int rc;
    Py_BEGIN_ALLOW_THREADS
    rc = sc_engine_get_gop_by_pts(self->handle, (int64_t)pts, &g);
    Py_END_ALLOW_THREADS
    if (rc != SC_OK) {
        set_error_from_code(rc);
        return NULL;
    }
    return gop_info_to_dict(&g);
}

static PyObject* Engine_get_gop_chunks(EngineObject* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = { "gop_id", "track_mask", NULL };
    unsigned long long gop_id = 0;
    unsigned int mask = SC_TRACK_ALL;
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "K|I", kwlist, &gop_id, &mask)) {
        return NULL;
    }
    size_t needed = 0;
    int rc;
    Py_BEGIN_ALLOW_THREADS
    rc = sc_engine_get_gop_chunks(self->handle, (uint64_t)gop_id, mask, NULL, 0, &needed);
    Py_END_ALLOW_THREADS
    if (rc != SC_OK) {
        set_error_from_code(rc);
        return NULL;
    }
    PyObject* list = PyList_New(0);
    if (!list || needed == 0) {
        return list;
    }
    sc_chunk_view_t* views = (sc_chunk_view_t*)PyMem_Calloc(needed, sizeof(sc_chunk_view_t));
    if (!views) {
        Py_DECREF(list);
        return PyErr_NoMemory();
    }
    size_t written = 0;
    Py_BEGIN_ALLOW_THREADS
    rc = sc_engine_get_gop_chunks(self->handle, (uint64_t)gop_id, mask, views, needed, &written);
    Py_END_ALLOW_THREADS
    if (rc != SC_OK) {
        PyMem_Free(views);
        Py_DECREF(list);
        set_error_from_code(rc);
        return NULL;
    }
    size_t count = written < needed ? written : needed;
    for (size_t i = 0; i < count; ++i) {
        if (views[i].internal_ref == NULL) continue;
        PyObject* ch = make_chunk_object(views[i], (PyObject*)self);
        if (!ch || PyList_Append(list, ch) != 0) {
            Py_XDECREF(ch);
            for (size_t j = i + 1; j < count; ++j) {
                sc_chunk_release(&views[j]);
            }
            PyMem_Free(views);
            Py_DECREF(list);
            return NULL;
        }
        Py_DECREF(ch);
    }
    PyMem_Free(views);
    return list;
}

static PyObject* Engine_write_audio_pcm(EngineObject* self, PyObject* arg) {
    Py_buffer buf;
    if (PyObject_GetBuffer(arg, &buf, PyBUF_SIMPLE) != 0) {
        return NULL;
    }
    size_t frame_bytes = (size_t)self->audio_channels * sizeof(float);
    size_t frames = frame_bytes > 0 ? ((size_t)buf.len / frame_bytes) : 0;
    size_t wrote = 0;
    Py_BEGIN_ALLOW_THREADS
    wrote = sc_engine_audio_write_pcm(self->handle, (const float*)buf.buf, frames);
    Py_END_ALLOW_THREADS
    PyBuffer_Release(&buf);
    return PyLong_FromSize_t(wrote);
}

static PyObject* Engine_read_audio_pcm(EngineObject* self, PyObject* arg) {
    Py_buffer buf;
    if (PyObject_GetBuffer(arg, &buf, PyBUF_WRITABLE) != 0) {
        return NULL;
    }
    size_t frame_bytes = (size_t)self->audio_channels * sizeof(float);
    size_t frames = frame_bytes > 0 ? ((size_t)buf.len / frame_bytes) : 0;
    size_t got = 0;
    Py_BEGIN_ALLOW_THREADS
    got = sc_engine_audio_read_pcm(self->handle, (float*)buf.buf, frames);
    Py_END_ALLOW_THREADS
    PyBuffer_Release(&buf);
    return PyLong_FromSize_t(got);
}

static PyObject* Engine_set_latency(EngineObject* self, PyObject* arg) {
    long long d_out = PyLong_AsLongLong(arg);
    if (PyErr_Occurred()) return NULL;
    int rc = sc_engine_set_audio_output_latency_us(self->handle, (int64_t)d_out);
    if (rc != SC_OK) {
        set_error_from_code(rc);
        return NULL;
    }
    Py_RETURN_NONE;
}

static PyObject* Engine_get_video_offset(EngineObject* self, void* Py_UNUSED(c)) {
    return PyLong_FromLongLong((long long)sc_engine_get_local_video_offset_us(self->handle));
}

static PyObject* Engine_start(EngineObject* self, PyObject* args) {
    long long now_us = 0;
    if (!PyArg_ParseTuple(args, "|L", &now_us)) return NULL;
    int rc;
    Py_BEGIN_ALLOW_THREADS
    rc = sc_engine_start(self->handle, (int64_t)now_us);
    Py_END_ALLOW_THREADS
    if (rc != SC_OK) {
        set_error_from_code(rc);
        return NULL;
    }
    Py_RETURN_NONE;
}

static PyObject* Engine_stop(EngineObject* self, PyObject* args) {
    long long now_us = 0;
    if (!PyArg_ParseTuple(args, "|L", &now_us)) return NULL;
    int rc;
    Py_BEGIN_ALLOW_THREADS
    rc = sc_engine_stop(self->handle, (int64_t)now_us);
    Py_END_ALLOW_THREADS
    if (rc != SC_OK) {
        set_error_from_code(rc);
        return NULL;
    }
    Py_RETURN_NONE;
}

static PyObject* Engine_set_rate(EngineObject* self, PyObject* arg) {
    double rate = PyFloat_AsDouble(arg);
    if (PyErr_Occurred()) return NULL;
    int rc;
    Py_BEGIN_ALLOW_THREADS
    rc = sc_engine_set_rate(self->handle, (float)rate);
    Py_END_ALLOW_THREADS
    if (rc != SC_OK) {
        set_error_from_code(rc);
        return NULL;
    }
    Py_RETURN_NONE;
}

static PyObject* Engine_seek_pts(EngineObject* self, PyObject* arg) {
    long long pts = PyLong_AsLongLong(arg);
    if (PyErr_Occurred()) return NULL;
    int rc;
    Py_BEGIN_ALLOW_THREADS
    rc = sc_engine_seek_pts(self->handle, (int64_t)pts);
    Py_END_ALLOW_THREADS
    if (rc != SC_OK) {
        set_error_from_code(rc);
        return NULL;
    }
    Py_RETURN_NONE;
}

static PyObject* Engine_update_net(EngineObject* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = { "packet_loss_rate", "jitter_ms", "buffer_level_ms", "now_us", "network_restored", NULL };
    sc_net_metrics_t m;
    memset(&m, 0, sizeof(m));
    int restored = 0;
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|fffLp", kwlist,
            &m.packet_loss_rate, &m.jitter_ms, &m.buffer_level_ms, &m.now_us, &restored)) {
        return NULL;
    }
    m.network_restored = (uint8_t)(restored ? 1 : 0);
    int rc;
    Py_BEGIN_ALLOW_THREADS
    rc = sc_engine_update_network_metrics(self->handle, &m);
    Py_END_ALLOW_THREADS
    if (rc != SC_OK) {
        set_error_from_code(rc);
        return NULL;
    }
    Py_RETURN_NONE;
}

static PyObject* Engine_get_fsm_state(EngineObject* self, void* Py_UNUSED(c)) {
    return PyLong_FromLong((long)sc_engine_get_state(self->handle));
}

static PyObject* Engine_telemetry(EngineObject* self, PyObject* Py_UNUSED(ignored)) {
    sc_telemetry_t t;
    memset(&t, 0, sizeof(t));
    int rc;
    Py_BEGIN_ALLOW_THREADS
    rc = sc_engine_get_telemetry(self->handle, &t);
    Py_END_ALLOW_THREADS
    if (rc != SC_OK) {
        set_error_from_code(rc);
        return NULL;
    }
    return Py_BuildValue(
        "{s:i,s:f,s:d,s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:L,s:L}",
        "fsm_state", (int)t.fsm_state,
        "current_rate", t.current_rate,
        "resample_ratio", t.resample_ratio,
        "fsm_transitions", (unsigned long long)t.fsm_transitions,
        "dropped_b_frames", (unsigned long long)t.dropped_b_frames,
        "dropped_p_frames", (unsigned long long)t.dropped_p_frames,
        "dropped_audio_frames", (unsigned long long)t.dropped_audio_frames,
        "live_gops", (unsigned long long)t.live_gops,
        "live_chunks", (unsigned long long)t.live_chunks,
        "audio_underruns", (unsigned long long)t.audio_underruns,
        "audio_overruns", (unsigned long long)t.audio_overruns,
        "audio_output_latency_us", (long long)t.audio_output_latency_us,
        "local_video_offset_us", (long long)t.local_video_offset_us
    );
}

static PyMethodDef Engine_methods[] = {
    {"ingest_chunk", (PyCFunction)(void(*)(void))Engine_ingest_chunk, METH_VARARGS | METH_KEYWORDS, "Ingest chunk into GOP arena (GIL released)."},
    {"publish_chunk", (PyCFunction)(void(*)(void))Engine_publish_chunk, METH_VARARGS | METH_KEYWORDS, "Ingest once & zero-copy fan-out to subscribers (GIL released)."},
    {"subscribe", (PyCFunction)(void(*)(void))Engine_subscribe, METH_VARARGS | METH_KEYWORDS, "Subscribe with track mask and optional rewind offset."},
    {"get_gop_by_id", (PyCFunction)Engine_get_gop_by_id, METH_O, "Lookup GOP info by gop_id."},
    {"get_gop_by_pts", (PyCFunction)Engine_get_gop_by_pts, METH_O, "Lookup GOP info by PTS (us)."},
    {"get_gop_chunks", (PyCFunction)(void(*)(void))Engine_get_gop_chunks, METH_VARARGS | METH_KEYWORDS, "Fetch zero-copy Chunks for a GOP filtered by track_mask."},
    {"write_audio_pcm", (PyCFunction)Engine_write_audio_pcm, METH_O, "Write interleaved float32 PCM frames to lock-free SPSC ring."},
    {"read_audio_pcm", (PyCFunction)Engine_read_audio_pcm, METH_O, "Read interleaved float32 PCM frames from lock-free SPSC ring."},
    {"set_audio_output_latency_us", (PyCFunction)Engine_set_latency, METH_O, "Set measured hardware/BT audio latency D_out (us)."},
    {"start", (PyCFunction)Engine_start, METH_VARARGS, "Start FSM (IDLE -> PREBUFFERING)."},
    {"stop", (PyCFunction)Engine_stop, METH_VARARGS, "Stop FSM (-> IDLE)."},
    {"set_rate", (PyCFunction)Engine_set_rate, METH_O, "Set playback/scrub rate (-4.0 .. +4.0)."},
    {"seek_pts", (PyCFunction)Engine_seek_pts, METH_O, "Seek to PTS (us)."},
    {"update_network_metrics", (PyCFunction)(void(*)(void))Engine_update_net, METH_VARARGS | METH_KEYWORDS, "Update network metrics driving the 7-state FSM."},
    {"telemetry", (PyCFunction)Engine_telemetry, METH_NOARGS, "Return telemetry dict snapshot."},
    {NULL, NULL, 0, NULL}
};

static PyGetSetDef Engine_getset[] = {
    {"fsm_state", (getter)Engine_get_fsm_state, NULL, "Current 7-state FSM state", NULL},
    {"local_video_offset_us", (getter)Engine_get_video_offset, NULL, "Local video delay offset D_out (us)", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyTypeObject EngineType = {
    PyVarObject_HEAD_INIT(NULL, 0)
    .tp_name = "streamcore.Engine",
    .tp_basicsize = sizeof(EngineObject),
    .tp_flags = Py_TPFLAGS_DEFAULT,
    .tp_doc = "Zero-copy StreamCore media engine (GIL-releasing C11 ABI wrapper).",
    .tp_new = PyType_GenericNew,
    .tp_init = (initproc)Engine_init,
    .tp_dealloc = (destructor)Engine_dealloc,
    .tp_methods = Engine_methods,
    .tp_getset = Engine_getset,
};

static PyObject* mod_abi_version(PyObject* Py_UNUSED(m), PyObject* Py_UNUSED(args)) {
    return PyLong_FromUnsignedLong((unsigned long)sc_abi_version());
}

static PyMethodDef module_methods[] = {
    {"abi_version", mod_abi_version, METH_NOARGS, "Return packed StreamCore C11 ABI version."},
    {NULL, NULL, 0, NULL}
};

static struct PyModuleDef streamcore_module = {
    PyModuleDef_HEAD_INIT,
    .m_name = "streamcore",
    .m_doc = "Zero-copy StreamCore Python bindings (Buffer Protocol + GIL release).",
    .m_size = -1,
    .m_methods = module_methods,
};

PyMODINIT_FUNC PyInit_streamcore(void) {
    if (PyType_Ready(&EngineType) < 0 ||
        PyType_Ready(&ChunkType) < 0 ||
        PyType_Ready(&SubscriptionType) < 0) {
        return NULL;
    }
    PyObject* m = PyModule_Create(&streamcore_module);
    if (!m) return NULL;

    Py_INCREF(&EngineType);
    Py_INCREF(&ChunkType);
    Py_INCREF(&SubscriptionType);
    if (PyModule_AddObject(m, "Engine", (PyObject*)&EngineType) < 0 ||
        PyModule_AddObject(m, "Chunk", (PyObject*)&ChunkType) < 0 ||
        PyModule_AddObject(m, "Subscription", (PyObject*)&SubscriptionType) < 0) {
        Py_DECREF(m);
        return NULL;
    }

    PyModule_AddIntMacro(m, SC_TRACK_NONE);
    PyModule_AddIntMacro(m, SC_TRACK_AUDIO);
    PyModule_AddIntMacro(m, SC_TRACK_VIDEO);
    PyModule_AddIntMacro(m, SC_TRACK_ALL);

    PyModule_AddIntMacro(m, SC_FRAME_AUDIO);
    PyModule_AddIntMacro(m, SC_FRAME_VIDEO_I);
    PyModule_AddIntMacro(m, SC_FRAME_VIDEO_P);
    PyModule_AddIntMacro(m, SC_FRAME_VIDEO_B);
    PyModule_AddIntMacro(m, SC_FRAME_METADATA);

    PyModule_AddIntMacro(m, SC_CHUNK_FLAG_KEYFRAME);
    PyModule_AddIntMacro(m, SC_CHUNK_FLAG_AUDIO);
    PyModule_AddIntMacro(m, SC_CHUNK_FLAG_VIDEO);
    PyModule_AddIntMacro(m, SC_CHUNK_FLAG_MMAP_BACKED);

    PyModule_AddIntMacro(m, SC_FSM_IDLE);
    PyModule_AddIntMacro(m, SC_FSM_PREBUFFERING);
    PyModule_AddIntMacro(m, SC_FSM_PLAY_FORWARD);
    PyModule_AddIntMacro(m, SC_FSM_SCRUB_FORWARD);
    PyModule_AddIntMacro(m, SC_FSM_SCRUB_BACKWARD);
    PyModule_AddIntMacro(m, SC_FSM_CONGESTION_GUARD);
    PyModule_AddIntMacro(m, SC_FSM_RECOVERING);

    return m;
}
