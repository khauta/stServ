# Each harness is one source file exporting LLVMFuzzerTestOneInput().
#   SC_BUILD_FUZZERS=ON (Clang)  -> coverage-guided libFuzzer binaries
#   otherwise                    -> seeded smoke tests run by ctest
function(sc_add_fuzz_harness name)
    add_executable(${name} ${name}.cpp)
    target_include_directories(${name} PRIVATE ${CMAKE_SOURCE_DIR})
    target_link_libraries(${name} PRIVATE ${ARGN} streamcore_compile_options)
    if(SC_BUILD_FUZZERS)
        target_link_options(${name} PRIVATE -fsanitize=fuzzer)
    else()
        target_sources(${name} PRIVATE standalone_main.cpp)
        add_test(NAME ${name} COMMAND ${name})
    endif()
endfunction()

sc_add_fuzz_harness(fuzz_gop_arena streamcore_core)
sc_add_fuzz_harness(fuzz_slab_allocator streamcore_core)
if(SC_BUILD_TRANSPORT)
    sc_add_fuzz_harness(fuzz_moq_frame streamcore_transport)
    sc_add_fuzz_harness(fuzz_c_abi streamcore)
endif()
