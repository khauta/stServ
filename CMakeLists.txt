cmake_minimum_required(VERSION 3.22)

project(StreamCore
    VERSION 0.2.0
    DESCRIPTION "Zero-copy cross-platform media streaming SDK and cloud OTT monorepo"
    LANGUAGES C CXX
)

# ------------------------------------------------------------------------------
# Build Options
# ------------------------------------------------------------------------------
option(SC_BUILD_TESTS "Build deterministic unit and integration test suite" ON)
option(SC_BUILD_SHARED "Build shared libstreamcore with C11 ABI" ON)
option(SC_BUILD_TRANSPORT "Build zero-copy transport layer (MoQ, RS-FEC, Fan-Out Router)" ON)
option(SC_EMBEDDED_PROFILE "Enable embedded profile (-fno-exceptions -fno-rtti)" OFF)
option(SC_ENABLE_ASAN "Enable AddressSanitizer" OFF)
option(SC_ENABLE_UBSAN "Enable UndefinedBehaviorSanitizer" OFF)
option(SC_ENABLE_TSAN "Enable ThreadSanitizer" OFF)
option(SC_BUILD_FUZZERS "Build coverage-guided libFuzzer harnesses (requires Clang)" OFF)
option(SC_WARNINGS_AS_ERRORS "Treat compiler warnings as errors" ON)

# Reserved phase toggles (implemented in subsequent phases)
option(SC_BUILD_HAL "Build platform HAL backends" ON)
option(SC_BUILD_PYTHON "Build Python bindings (nanobind when available, else C11 Buffer Protocol ext)" ON)

if(SC_ENABLE_TSAN AND SC_ENABLE_ASAN)
    message(FATAL_ERROR "SC_ENABLE_TSAN and SC_ENABLE_ASAN cannot be enabled simultaneously.")
endif()
if(SC_BUILD_FUZZERS AND NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    message(FATAL_ERROR "SC_BUILD_FUZZERS requires Clang (set CC=clang CXX=clang++).")
endif()

# ------------------------------------------------------------------------------
# Language Standards
# ------------------------------------------------------------------------------
set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_C_EXTENSIONS OFF)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

set(CMAKE_POSITION_INDEPENDENT_CODE ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# ------------------------------------------------------------------------------
# Shared Compiler & Sanitizer Interface Target
# ------------------------------------------------------------------------------
add_library(streamcore_compile_options INTERFACE)

if(MSVC)
    target_compile_options(streamcore_compile_options INTERFACE
        /W4
        /permissive-
        /Zc:__cplusplus
        $<$<BOOL:${SC_WARNINGS_AS_ERRORS}>:/WX>
        $<$<AND:$<COMPILE_LANGUAGE:CXX>,$<BOOL:${SC_EMBEDDED_PROFILE}>>:/EHs-c- /GR->
    )
    target_compile_definitions(streamcore_compile_options INTERFACE
        $<$<BOOL:${SC_EMBEDDED_PROFILE}>:_HAS_EXCEPTIONS=0>
    )
else()
    target_compile_options(streamcore_compile_options INTERFACE
        -Wall
        -Wextra
        -Wpedantic
        -Wconversion
        -Wsign-conversion
        -Wshadow
        -Wdouble-promotion
        $<$<COMPILE_LANGUAGE:CXX>:-Wnon-virtual-dtor>
        $<$<BOOL:${SC_WARNINGS_AS_ERRORS}>:-Werror>
        $<$<AND:$<COMPILE_LANGUAGE:CXX>,$<BOOL:${SC_EMBEDDED_PROFILE}>>:-fno-exceptions -fno-rtti>
    )
endif()

set(_sc_sanitizers "")
if(SC_ENABLE_ASAN)
    list(APPEND _sc_sanitizers address)
endif()
if(SC_ENABLE_UBSAN)
    list(APPEND _sc_sanitizers undefined)
endif()
if(SC_ENABLE_TSAN)
    list(APPEND _sc_sanitizers thread)
endif()

if(_sc_sanitizers AND NOT MSVC)
    string(JOIN "," _sc_san_str ${_sc_sanitizers})
    target_compile_options(streamcore_compile_options INTERFACE
        -fsanitize=${_sc_san_str}
        -fno-sanitize-recover=all # A UBSan report must fail the test, not just print.
        # The vptr check needs RTTI, which the runtime libraries are built without.
        $<$<AND:$<COMPILE_LANGUAGE:CXX>,$<BOOL:${SC_ENABLE_UBSAN}>>:-fno-sanitize=vptr>
        -fno-omit-frame-pointer
    )
    target_link_options(streamcore_compile_options INTERFACE
        -fsanitize=${_sc_san_str}
        -fno-omit-frame-pointer
    )
endif()

if(SC_BUILD_FUZZERS)
    target_compile_options(streamcore_compile_options INTERFACE -fsanitize=fuzzer-no-link)
endif()

# Applied to the runtime libraries only; tests and bindings keep the defaults.
add_library(streamcore_no_exceptions INTERFACE)
if(MSVC)
    target_compile_options(streamcore_no_exceptions INTERFACE
        $<$<COMPILE_LANGUAGE:CXX>:/EHs-c- /GR->)
    target_compile_definitions(streamcore_no_exceptions INTERFACE _HAS_EXCEPTIONS=0)
else()
    target_compile_options(streamcore_no_exceptions INTERFACE
        $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions -fno-rtti>)
endif()

# ------------------------------------------------------------------------------
# Threads
# ------------------------------------------------------------------------------
find_package(Threads REQUIRED)

# ------------------------------------------------------------------------------
# Core Media Engine (Phase 1) & Transport Layer (Phase 2)
# ------------------------------------------------------------------------------
add_subdirectory(core)
if(SC_BUILD_TRANSPORT)
    add_subdirectory(transport)
endif()
if(SC_BUILD_HAL)
    add_subdirectory(hal)
endif()

# ------------------------------------------------------------------------------
# Stable C11 ABI Library
# ------------------------------------------------------------------------------
if(SC_BUILD_SHARED)
    set(_sc_abi_lib_type SHARED)
else()
    set(_sc_abi_lib_type STATIC)
endif()

add_library(streamcore ${_sc_abi_lib_type}
    abi/streamcore_abi.cpp
)
add_library(StreamCore::streamcore ALIAS streamcore)

target_include_directories(streamcore
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/abi>
        $<INSTALL_INTERFACE:include>
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
)

target_link_libraries(streamcore
    PRIVATE
        streamcore_core
        $<$<BOOL:${SC_BUILD_TRANSPORT}>:streamcore_transport>
        streamcore_compile_options
        Threads::Threads
)

target_compile_definitions(streamcore
    PRIVATE
        SC_BUILDING_DLL
        $<$<BOOL:${SC_BUILD_TRANSPORT}>:SC_HAVE_TRANSPORT=1>
)

if(NOT MSVC)
    target_compile_options(streamcore PRIVATE -fvisibility=hidden)
    if(SC_BUILD_SHARED AND NOT APPLE)
        target_link_options(streamcore PRIVATE -Wl,--exclude-libs,ALL)
    endif()
endif()

set_target_properties(streamcore PROPERTIES
    OUTPUT_NAME streamcore
    VERSION ${PROJECT_VERSION}
    SOVERSION ${PROJECT_VERSION_MAJOR}
    C_VISIBILITY_PRESET hidden
    CXX_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN ON
)

# ------------------------------------------------------------------------------
# Testing & Python Bindings
# ------------------------------------------------------------------------------
if(SC_BUILD_TESTS)
    enable_testing()
endif()

if(SC_BUILD_PYTHON)
    add_subdirectory(bindings/python)
endif()

if(SC_BUILD_TESTS)
    add_subdirectory(tests)
    add_subdirectory(fuzz)
endif()

# ------------------------------------------------------------------------------
# Install Rules
# ------------------------------------------------------------------------------
set(_sc_install_targets streamcore streamcore_core)
if(SC_BUILD_TRANSPORT)
    list(APPEND _sc_install_targets streamcore_transport)
endif()
if(SC_BUILD_HAL)
    list(APPEND _sc_install_targets streamcore_hal)
endif()
install(TARGETS ${_sc_install_targets}
    RUNTIME DESTINATION bin
    LIBRARY DESTINATION lib
    ARCHIVE DESTINATION lib
)
install(FILES abi/streamcore.h DESTINATION include)
