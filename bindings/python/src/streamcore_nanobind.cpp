// Alternative nanobind binding (built when SC_PYTHON_BACKEND=NANOBIND and
// `nanobind` is installed in the active Python environment).
#include "streamcore.h"

#include <nanobind/nanobind.h>
#include <nanobind/ndarray.h>
#include <nanobind/stl/optional.h>
#include <nanobind/stl/string.h>

#include <cstring>
#include <memory>

namespace nb = nanobind;

namespace {

struct EngineHolder {
    sc_engine_t* handle = nullptr;
    explicit EngineHolder(const sc_config_t& cfg) {
        nb::gil_scoped_release release;
        handle = sc_engine_create(&cfg);
    }
    ~EngineHolder() {
        if (handle != nullptr) {
            nb::gil_scoped_release release;
            sc_engine_destroy(handle);
        }
    }
};

struct ChunkHolder {
    sc_chunk_view_t view{};
    std::shared_ptr<EngineHolder> engine;
    ~ChunkHolder() {
        if (view.internal_ref != nullptr) {
            nb::gil_scoped_release release;
            sc_chunk_release(&view);
        }
    }
};

} // namespace

NB_MODULE(streamcore, m) {
    m.doc() = "StreamCore zero-copy nanobind bindings (GIL-releasing + ndarray view)";
    m.def("abi_version", &sc_abi_version);

    nb::class_<ChunkHolder>(m, "Chunk")
        .def_prop_ro("pts_us", [](const ChunkHolder& c) { return c.view.pts_us; })
        .def_prop_ro("gop_id", [](const ChunkHolder& c) { return c.view.gop_id; })
        .def_prop_ro("len", [](const ChunkHolder& c) { return c.view.len; })
        .def("as_array", [](const ChunkHolder& c) {
            // Zero-copy read-only view backed by ChunkHolder lifetime capsule.
            size_t shape[1] = { c.view.len };
            return nb::ndarray<nb::numpy, const uint8_t, nb::ndim<1>>(
                c.view.data, 1, shape, nb::cast(c));
        }, nb::rv_policy::reference_internal);

    nb::class_<EngineHolder>(m, "Engine")
        .def("__init__", [](EngineHolder* self, size_t ring_cache_bytes) {
            sc_config_t cfg;
            sc_config_default(&cfg);
            cfg.ring_cache_bytes = ring_cache_bytes;
            new (self) EngineHolder(cfg);
        }, nb::arg("ring_cache_bytes") = 64u * 1024u * 1024u)
        .def("start", [](EngineHolder& e, int64_t now_us) {
            nb::gil_scoped_release release;
            return sc_engine_start(e.handle, now_us);
        }, nb::arg("now_us") = 0)
        .def("set_rate", [](EngineHolder& e, float rate) {
            nb::gil_scoped_release release;
            return sc_engine_set_rate(e.handle, rate);
        })
        .def("fsm_state", [](const EngineHolder& e) {
            return static_cast<int>(sc_engine_get_state(e.handle));
        });
}
