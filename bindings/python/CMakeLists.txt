if(SC_EMBEDDED_PROFILE)
    message(STATUS "Skipping Python extension module in SC_EMBEDDED_PROFILE.")
    return()
endif()

find_package(Python3 COMPONENTS Interpreter Development.Module)
if(NOT Python3_FOUND)
    message(STATUS "Python3 development headers not found; skipping Python bindings.")
    return()
endif()

set(SC_PYTHON_BACKEND "AUTO" CACHE STRING "Python binding backend: AUTO, NANOBIND, or CAPI")

set(_use_nanobind FALSE)
if(SC_PYTHON_BACKEND STREQUAL "NANOBIND")
    find_package(nanobind CONFIG REQUIRED)
    set(_use_nanobind TRUE)
elseif(SC_PYTHON_BACKEND STREQUAL "AUTO")
    find_package(nanobind CONFIG QUIET)
    if(nanobind_FOUND)
        set(_use_nanobind TRUE)
    endif()
endif()

if(_use_nanobind)
    nanobind_add_module(streamcore_py src/streamcore_nanobind.cpp)
    target_link_libraries(streamcore_py PRIVATE streamcore)
    set_target_properties(streamcore_py PROPERTIES OUTPUT_NAME streamcore)
else()
    Python3_add_library(streamcore_py MODULE WITH_SOABI src/streamcore_cpython.c)
    target_include_directories(streamcore_py PRIVATE ${CMAKE_SOURCE_DIR}/abi)
    target_link_libraries(streamcore_py PRIVATE streamcore)
    if(NOT MSVC)
        target_compile_options(streamcore_py PRIVATE -Wall -Wextra -Werror)
    endif()
    set_target_properties(streamcore_py PROPERTIES
        OUTPUT_NAME streamcore
        PREFIX ""
        C_VISIBILITY_PRESET hidden
    )
    if(SC_BUILD_TESTS AND NOT SC_ENABLE_ASAN AND NOT SC_ENABLE_TSAN)
        add_test(
            NAME python_bindings
            COMMAND ${CMAKE_COMMAND} -E env
                PYTHONPATH=$<TARGET_FILE_DIR:streamcore_py>
                ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/test_streamcore.py
        )
    endif()
endif()
