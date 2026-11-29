cmake_minimum_required(VERSION 3.20)
project(kvstore VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

set(KV_SANITIZE "" CACHE STRING "Sanitizer mode: (empty)|address|thread")
set_property(CACHE KV_SANITIZE PROPERTY STRINGS "" address thread)

option(KV_BUILD_TESTS "Build the test suite" ON)
option(KV_BUILD_BENCH "Build the benchmark load generator" ON)

add_compile_options(-Wall -Wextra -Wpedantic -Werror)

# GCC 12+ reports a known false-positive -Wmaybe-uninitialized inside
# libstdc++'s <regex>/<functional> headers (pulled in by the tests); with
# -Werror that breaks the build on GCC 15. Keep it as a warning.
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
  add_compile_options(-Wno-error=maybe-uninitialized)
endif()

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  add_compile_options(-fno-omit-frame-pointer)
endif()

if(KV_SANITIZE STREQUAL "address")
  add_compile_options(-fsanitize=address,undefined)
  add_link_options(-fsanitize=address,undefined)
  message(STATUS "KV: building with AddressSanitizer + UBSan")
elseif(KV_SANITIZE STREQUAL "thread")
  add_compile_options(-fsanitize=thread)
  add_link_options(-fsanitize=thread)
  message(STATUS "KV: building with ThreadSanitizer")
endif()

set(THREADS_PREFER_PTHREAD_FLAG ON)
find_package(Threads REQUIRED)

# ---------------------------------------------------------------------------
# Core library: protocol + storage + wal + net. Sources are appended per phase.
# ---------------------------------------------------------------------------
add_library(kv_core STATIC
  src/version.cpp
  src/storage/sharded_map.cpp
  src/protocol/protocol.cpp
  src/wal/crc32.cpp
  src/wal/wal.cpp
  src/net/event_loop.cpp
  src/net/socket_utils.cpp
  src/net/worker.cpp
  src/net/server.cpp
  src/server/config.cpp
  src/server/kv_handler.cpp
)
target_include_directories(kv_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(kv_core PUBLIC Threads::Threads)
target_compile_definitions(kv_core PRIVATE _GNU_SOURCE)

# ---------------------------------------------------------------------------
# Server
# ---------------------------------------------------------------------------
add_executable(kvserver
  src/server/main.cpp
)
target_link_libraries(kvserver PRIVATE kv_core)

# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------
if(KV_BUILD_TESTS)
  enable_testing()

  add_executable(unit_tests
    tests/unit/main.cpp
    tests/unit/storage_test.cpp
    tests/unit/protocol_test.cpp
    tests/unit/wal_test.cpp
    tests/unit/regression_test.cpp
  )
  target_link_libraries(unit_tests PRIVATE kv_core)
  target_include_directories(unit_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/tests/third_party)

  add_test(NAME unit COMMAND unit_tests)

  add_executable(stress_test
    tests/stress_test.cpp
  )
  target_link_libraries(stress_test PRIVATE kv_core)
  add_test(NAME stress COMMAND stress_test 3000)

  add_executable(fuzz_test
    tests/fuzz_test.cpp
  )
  target_link_libraries(fuzz_test PRIVATE kv_core)
  add_test(NAME fuzz COMMAND fuzz_test 2000000)
  set_tests_properties(fuzz PROPERTIES TIMEOUT 300)

  add_executable(server_test
    tests/unit/main.cpp
    tests/integration/server_test.cpp
  )
  target_link_libraries(server_test PRIVATE kv_core)
  target_include_directories(server_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/tests/third_party)
  add_test(NAME server COMMAND server_test)
  set_tests_properties(server PROPERTIES TIMEOUT 120)

  add_executable(recovery_test
    tests/unit/main.cpp
    tests/integration/recovery_test.cpp
  )
  target_link_libraries(recovery_test PRIVATE kv_core)
  target_include_directories(recovery_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/tests/third_party)
  add_test(NAME recovery COMMAND recovery_test)
  set_tests_properties(recovery PROPERTIES TIMEOUT 600)

  if(KV_SANITIZE STREQUAL "address")
    set_tests_properties(unit PROPERTIES ENVIRONMENT "ASAN_OPTIONS=detect_leaks=1:halt_on_error=1")
  endif()
endif()

if(KV_BUILD_BENCH)
  add_executable(load_gen bench/load_gen.cpp)
  target_link_libraries(load_gen PRIVATE kv_core)
endif()
