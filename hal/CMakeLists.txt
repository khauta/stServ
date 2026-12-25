include(CheckIncludeFile)
include(CheckIncludeFileCXX)

set(_sc_hal_sources
    embedded/embedded_hal.cpp
)

if(CMAKE_SYSTEM_NAME STREQUAL "Linux" OR ANDROID)
    list(APPEND _sc_hal_sources
        linux/linux_epoll_reactor.cpp
        linux/linux_audio.cpp
    )
    check_include_file_cxx("linux/videodev2.h" SC_HAVE_V4L2_HEADER)
    if(SC_HAVE_V4L2_HEADER)
        list(APPEND _sc_hal_sources linux/linux_v4l2_codec.cpp)
    endif()
    check_include_file("liburing.h" SC_HAVE_LIBURING_HEADER)
    check_include_file("alsa/asoundlib.h" SC_HAVE_ALSA_HEADER)
    check_include_file("pipewire-0.3/pipewire/pipewire.h" SC_HAVE_PIPEWIRE_HEADER)
    check_include_file("va/va.h" SC_HAVE_VAAPI_HEADER)
endif()

if(ANDROID)
    list(APPEND _sc_hal_sources android/android_hal.cpp)
endif()

if(APPLE)
    list(APPEND _sc_hal_sources apple/apple_hal.cpp)
endif()

if(WIN32)
    list(APPEND _sc_hal_sources windows/windows_hal.cpp)
endif()

add_library(streamcore_hal STATIC ${_sc_hal_sources})
add_library(StreamCore::hal ALIAS streamcore_hal)

target_include_directories(streamcore_hal
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_SOURCE_DIR}>
        $<INSTALL_INTERFACE:include>
)

target_compile_definitions(streamcore_hal
    PUBLIC
        $<$<BOOL:${SC_HAVE_V4L2_HEADER}>:SC_HAVE_V4L2=1>
        $<$<BOOL:${SC_HAVE_LIBURING_HEADER}>:SC_HAVE_LIBURING=1>
        $<$<BOOL:${SC_HAVE_ALSA_HEADER}>:SC_HAVE_ALSA=1>
        $<$<BOOL:${SC_HAVE_PIPEWIRE_HEADER}>:SC_HAVE_PIPEWIRE=1>
        $<$<BOOL:${SC_HAVE_VAAPI_HEADER}>:SC_HAVE_VAAPI=1>
)

target_link_libraries(streamcore_hal
    PUBLIC
        streamcore_core
        streamcore_compile_options
        Threads::Threads
    PRIVATE
        $<BUILD_INTERFACE:streamcore_no_exceptions>
)

set_target_properties(streamcore_hal PROPERTIES
    C_VISIBILITY_PRESET hidden
    CXX_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN ON
)
