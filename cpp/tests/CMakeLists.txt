include(FetchContent)
find_package(Threads REQUIRED)

find_package(GTest CONFIG QUIET)
if(NOT GTest_FOUND)
  FetchContent_Declare(
    googletest
    GIT_REPOSITORY https://github.com/google/googletest.git
    GIT_TAG v1.14.0)

  set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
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

bring_add_test(test_optimized_broadcast_queue test_optimized_broadcast_queue.cpp)
bring_add_test(test_optimized_broadcast_queue_spsc_experiment test_optimized_broadcast_queue_spsc_experiment.cpp)
bring_add_test(test_spsc_queue test_spsc_queue.cpp)
set_tests_properties(test_spsc_queue PROPERTIES TIMEOUT 90)
bring_add_test(test_broadcast_harness test_broadcast_harness.cpp)
set_tests_properties(test_broadcast_harness PROPERTIES TIMEOUT 30)
bring_add_test(test_masked_mpmc_queue test_masked_mpmc_queue.cpp)
set_tests_properties(test_masked_mpmc_queue PROPERTIES TIMEOUT 30)
bring_add_test(test_spmc_queue test_spmc_queue.cpp)
set_tests_properties(test_spmc_queue PROPERTIES TIMEOUT 90)
bring_add_test(test_optimized_broadcast_queue_2 test_optimized_broadcast_queue_2.cpp)
bring_add_test(test_optimized_broadcast_buffer test_optimized_broadcast_buffer.cpp)

add_executable(test_header_smoke test_header_smoke.cpp)
target_link_libraries(test_header_smoke PRIVATE bring::bring)
bring_enable_warnings(test_header_smoke)
add_test(NAME test_header_smoke COMMAND test_header_smoke)
