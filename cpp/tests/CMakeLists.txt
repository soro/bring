include(FetchContent)
find_package(Threads REQUIRED)

if(NOT TARGET GTest::gtest_main AND NOT TARGET gtest_main)
  find_package(GTest CONFIG QUIET)
endif()
if(NOT TARGET GTest::gtest_main AND NOT TARGET gtest_main)
  FetchContent_Declare(
    googletest
    GIT_REPOSITORY https://github.com/google/googletest.git
    GIT_TAG v1.14.0)

  set(INSTALL_GTEST OFF)
  if(NOT DEFINED gtest_force_shared_crt)
    set(gtest_force_shared_crt ON)
  endif()
  FetchContent_MakeAvailable(googletest)
endif()

set(BRING_GTEST_TARGET GTest::gtest)
if(NOT TARGET ${BRING_GTEST_TARGET})
  set(BRING_GTEST_TARGET gtest)
endif()

set(BRING_GTEST_MAIN_TARGET GTest::gtest_main)
if(NOT TARGET ${BRING_GTEST_MAIN_TARGET})
  set(BRING_GTEST_MAIN_TARGET gtest_main)
endif()

function(bring_add_test target source)
  add_executable(${target} ${source})
  target_link_libraries(${target} PRIVATE bring::bring ${BRING_GTEST_TARGET} ${BRING_GTEST_MAIN_TARGET} Threads::Threads)
  bring_enable_warnings(${target})
  add_test(NAME ${target} COMMAND ${target})
endfunction()

bring_add_test(test_spsc_queue queues/spsc/test_spsc_queue.cpp)
set_tests_properties(test_spsc_queue PROPERTIES TIMEOUT 90)
bring_add_test(test_spsc_byte_ring buffers/spsc/test_spsc_byte_ring.cpp)
set_tests_properties(test_spsc_byte_ring PROPERTIES TIMEOUT 30)
bring_add_test(test_masked_mpmc_queue queues/mpmc/test_masked_mpmc_queue.cpp)
set_tests_properties(test_masked_mpmc_queue PROPERTIES TIMEOUT 30)
bring_add_test(test_spmc_broadcast_queue queues/spmc/test_spmc_broadcast_queue.cpp)
set_tests_properties(test_spmc_broadcast_queue PROPERTIES TIMEOUT 90)
bring_add_test(test_spmc_byte_ring buffers/spmc/test_spmc_byte_ring.cpp)
set_tests_properties(test_spmc_byte_ring PROPERTIES TIMEOUT 45)

add_executable(test_header_smoke test_header_smoke.cpp)
target_link_libraries(test_header_smoke PRIVATE bring::bring)
bring_enable_warnings(test_header_smoke)
add_test(NAME test_header_smoke COMMAND test_header_smoke)

add_test(NAME test_cmake_package COMMAND "${CMAKE_COMMAND}"
  "-Dbring_source=${CMAKE_CURRENT_SOURCE_DIR}/.."
  "-Dbring_version=${PROJECT_VERSION}"
  "-Dgtest_source=${googletest_SOURCE_DIR}"
  "-Dgenerator=${CMAKE_GENERATOR}"
  "-Dplatform=${CMAKE_GENERATOR_PLATFORM}"
  "-Dtoolset=${CMAKE_GENERATOR_TOOLSET}"
  "-Dcompiler=${CMAKE_CXX_COMPILER}"
  "-Dtoolchain=${CMAKE_TOOLCHAIN_FILE}"
  -P "${CMAKE_CURRENT_SOURCE_DIR}/cmake/check_package.cmake")
