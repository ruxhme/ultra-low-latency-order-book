cmake_minimum_required(VERSION 3.20)
project(ultra_low_latency_lob LANGUAGES CXX)

if(POLICY CMP0167)
    cmake_policy(SET CMP0167 NEW)
endif()

option(HFT_ENABLE_LTO "Enable interprocedural optimization in Release builds" OFF)
option(HFT_ENABLE_SANITIZERS "Enable AddressSanitizer and UndefinedBehaviorSanitizer" OFF)
option(HFT_PROFILE_FRAME_POINTERS "Keep debug symbols and frame pointers for CPU profiling" OFF)

find_package(Threads REQUIRED)
find_package(Boost 1.74 REQUIRED)
find_package(OpenSSL REQUIRED)
include(CTest)

add_library(hft_core
    src/feed/itch.cpp
    src/feed/itch41.cpp
    src/feed/glimpse_snapshot.cpp
    src/feed/coinbase_l2.cpp
    src/feed/binary_file.cpp
    src/feed/itch_replay.cpp
    src/feed/moldudp64.cpp
    src/feed/pipeline.cpp
    src/feed/soupbintcp.cpp
    src/metrics.cpp
    src/net/udp_multicast_receiver.cpp
    src/net/coinbase_websocket.cpp
    src/net/nasdaq_ntf_client.cpp
    src/order_book.cpp
    src/order_entry/ouch5.cpp
    src/research/avellaneda_stoikov.cpp
    src/research/itch_bbo.cpp
    src/sim/itch_simulator.cpp
    src/thread_affinity.cpp
)
target_include_directories(hft_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_compile_features(hft_core PUBLIC cxx_std_20)
target_include_directories(hft_core SYSTEM PRIVATE ${Boost_INCLUDE_DIRS})
target_compile_definitions(hft_core PRIVATE BOOST_ERROR_CODE_HEADER_ONLY)
target_link_libraries(hft_core PUBLIC Threads::Threads OpenSSL::SSL OpenSSL::Crypto)

if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_compile_definitions(hft_core PRIVATE _GNU_SOURCE)
endif()

if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(hft_core PRIVATE -Wall -Wextra -Wpedantic -Wconversion -Wshadow)
endif()

add_executable(hft src/main.cpp)
target_link_libraries(hft PRIVATE hft_core)
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(hft PRIVATE -Wall -Wextra -Wpedantic -Wconversion -Wshadow)
endif()

add_executable(hft_itch41_replay src/itch41_replay_main.cpp)
target_link_libraries(hft_itch41_replay PRIVATE hft_core)
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(hft_itch41_replay PRIVATE -Wall -Wextra -Wpedantic -Wconversion -Wshadow)
endif()

add_executable(hft_nasdaq_ntf src/ntf_main.cpp)
target_link_libraries(hft_nasdaq_ntf PRIVATE hft_core)
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(hft_nasdaq_ntf PRIVATE -Wall -Wextra -Wpedantic -Wconversion -Wshadow)
endif()

add_executable(hft_book_profile benchmarks/book_profile.cpp)
target_link_libraries(hft_book_profile PRIVATE hft_core)
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(hft_book_profile PRIVATE -Wall -Wextra -Wpedantic -Wconversion -Wshadow)
    if(HFT_PROFILE_FRAME_POINTERS)
        target_compile_options(hft_core PRIVATE -g -fno-omit-frame-pointer)
        target_compile_options(hft_book_profile PRIVATE -g -fno-omit-frame-pointer)
    endif()
endif()

if(BUILD_TESTING)
    find_package(Python3 QUIET COMPONENTS Interpreter)
    if(Python3_Interpreter_FOUND)
        add_test(NAME hft_itch41_and_lobster_fixture
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/test_itch41.py
                $<TARGET_FILE:hft_itch41_replay>)
        set_tests_properties(hft_itch41_and_lobster_fixture PROPERTIES TIMEOUT 30)
    endif()
    foreach(verifier IN ITEMS verify_lobster_depth verify_itch_session)
        add_executable(${verifier} tests/${verifier}.cpp)
        target_link_libraries(${verifier} PRIVATE hft_core)
        if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
            target_compile_options(${verifier} PRIVATE -Wall -Wextra -Wpedantic -Wconversion -Wshadow)
        endif()
    endforeach()
    add_test(NAME hft_lobster_depth_fixture
        COMMAND ${CMAKE_COMMAND}
            "-DVERIFIER=$<TARGET_FILE:verify_lobster_depth>"
            "-DTEST_ROOT=${CMAKE_CURRENT_BINARY_DIR}/lobster-depth-fixture"
            -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/lobster_depth_fixture.cmake")
    set_tests_properties(hft_lobster_depth_fixture PROPERTIES TIMEOUT 30)
    add_executable(hft_tests tests/test_main.cpp)
    target_link_libraries(hft_tests PRIVATE hft_core)
    if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
        target_compile_options(hft_tests PRIVATE -Wall -Wextra -Wpedantic -Wconversion -Wshadow)
    endif()
    add_test(NAME hft_unit_and_integration COMMAND hft_tests)
    set_tests_properties(hft_unit_and_integration PROPERTIES TIMEOUT 60)
    add_test(NAME hft_threaded_pipeline_benchmark COMMAND hft bench-pipeline 10000)
    set_tests_properties(hft_threaded_pipeline_benchmark PROPERTIES TIMEOUT 30)
    add_test(NAME hft_slab_profiling_trace COMMAND hft_book_profile slab base latency --orders 4096 --iterations 8192)
    add_test(NAME hft_stl_profiling_trace COMMAND hft_book_profile stl base throughput --orders 4096 --iterations 8192)
    set_tests_properties(hft_slab_profiling_trace hft_stl_profiling_trace PROPERTIES TIMEOUT 30)
endif()

if(HFT_ENABLE_SANITIZERS)
    if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
        message(FATAL_ERROR "HFT_ENABLE_SANITIZERS requires Clang or GCC")
    endif()
    set(HFT_SANITIZER_TARGETS hft_core hft hft_itch41_replay hft_nasdaq_ntf hft_book_profile)
    if(BUILD_TESTING)
        list(APPEND HFT_SANITIZER_TARGETS hft_tests verify_lobster_depth verify_itch_session)
    endif()
    foreach(target IN LISTS HFT_SANITIZER_TARGETS)
        target_compile_options(${target} PRIVATE -fsanitize=address,undefined -fno-omit-frame-pointer)
        target_link_options(${target} PRIVATE -fsanitize=address,undefined)
    endforeach()
endif()

if(HFT_ENABLE_LTO)
    include(CheckIPOSupported)
    check_ipo_supported(RESULT HFT_IPO_SUPPORTED OUTPUT HFT_IPO_ERROR)
    if(HFT_IPO_SUPPORTED)
        set_property(TARGET hft_core hft PROPERTY INTERPROCEDURAL_OPTIMIZATION TRUE)
    else()
        message(FATAL_ERROR "LTO is not supported: ${HFT_IPO_ERROR}")
    endif()
endif()
