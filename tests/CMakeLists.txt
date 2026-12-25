# Keep assertions active in test executables even under Release/Embedded builds
# while keeping core libraries compiled with full optimization flags.
string(REPLACE "-DNDEBUG" "" CMAKE_C_FLAGS_RELEASE "${CMAKE_C_FLAGS_RELEASE}")
string(REPLACE "-DNDEBUG" "" CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE}")
string(REPLACE "-DNDEBUG" "" CMAKE_C_FLAGS_RELWITHDEBINFO "${CMAKE_C_FLAGS_RELWITHDEBINFO}")
string(REPLACE "-DNDEBUG" "" CMAKE_CXX_FLAGS_RELWITHDEBINFO "${CMAKE_CXX_FLAGS_RELWITHDEBINFO}")

add_executable(test_c11_abi test_c11_abi.c)
target_link_libraries(test_c11_abi PRIVATE streamcore streamcore_compile_options)
if(NOT MSVC)
    target_compile_options(test_c11_abi PRIVATE -Wall -Wextra -Wpedantic -Werror)
endif()
add_test(NAME c11_abi COMMAND test_c11_abi)

add_executable(test_spsc_ring test_spsc_ring.cpp)
target_link_libraries(test_spsc_ring PRIVATE streamcore_core)
add_test(NAME spsc_ring COMMAND test_spsc_ring)

add_executable(test_gop_arena test_gop_arena.cpp)
target_link_libraries(test_gop_arena PRIVATE streamcore_core)
add_test(NAME gop_arena COMMAND test_gop_arena)

add_executable(test_epoch_reclamation test_epoch_reclamation.cpp)
target_link_libraries(test_epoch_reclamation PRIVATE streamcore_core)
add_test(NAME epoch_reclamation COMMAND test_epoch_reclamation)

add_executable(test_audio_dsp test_audio_dsp.cpp)
target_link_libraries(test_audio_dsp PRIVATE streamcore_core)
add_test(NAME audio_dsp COMMAND test_audio_dsp)

add_executable(test_stream_fsm test_stream_fsm.cpp)
target_link_libraries(test_stream_fsm PRIVATE streamcore_core)
add_test(NAME stream_fsm COMMAND test_stream_fsm)

add_executable(test_network_sim test_network_sim.cpp)
target_link_libraries(test_network_sim PRIVATE streamcore_core)
add_test(NAME network_sim COMMAND test_network_sim)

if(SC_BUILD_TRANSPORT)
    add_executable(test_transport_moq test_transport_moq.cpp)
    target_link_libraries(test_transport_moq PRIVATE streamcore_transport)
    add_test(NAME transport_moq COMMAND test_transport_moq)

    add_executable(test_transport_fec test_transport_fec.cpp)
    target_link_libraries(test_transport_fec PRIVATE streamcore_transport)
    add_test(NAME transport_fec COMMAND test_transport_fec)

    add_executable(test_fanout_router test_fanout_router.cpp)
    target_link_libraries(test_fanout_router PRIVATE streamcore_transport)
    add_test(NAME fanout_router COMMAND test_fanout_router)
endif()

if(SC_BUILD_HAL)
    add_executable(test_hal test_hal.cpp)
    target_link_libraries(test_hal PRIVATE streamcore_hal)
    add_test(NAME hal COMMAND test_hal)
endif()
