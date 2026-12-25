add_library(streamcore_core STATIC
    cache/gop_ring_arena.cpp
    dsp/audio_dsp.cpp
    fsm/stream_fsm.cpp
    engine.cpp
)
add_library(StreamCore::core ALIAS streamcore_core)

target_include_directories(streamcore_core
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_SOURCE_DIR}>
        $<INSTALL_INTERFACE:include>
)

target_link_libraries(streamcore_core
    PUBLIC
        streamcore_compile_options
        Threads::Threads
    PRIVATE
        $<BUILD_INTERFACE:streamcore_no_exceptions>
)

set_target_properties(streamcore_core PROPERTIES
    C_VISIBILITY_PRESET hidden
    CXX_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN ON
)
