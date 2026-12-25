add_library(streamcore_transport STATIC
    moq/moq_frame.cpp
    multicast/rs_fec.cpp
    router/fanout_router.cpp
)
add_library(StreamCore::transport ALIAS streamcore_transport)

target_include_directories(streamcore_transport
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_SOURCE_DIR}>
        $<INSTALL_INTERFACE:include>
)

target_link_libraries(streamcore_transport
    PUBLIC
        streamcore_core
        streamcore_compile_options
        Threads::Threads
    PRIVATE
        $<BUILD_INTERFACE:streamcore_no_exceptions>
)

set_target_properties(streamcore_transport PROPERTIES
    C_VISIBILITY_PRESET hidden
    CXX_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN ON
)
