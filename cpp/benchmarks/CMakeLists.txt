find_package(Threads REQUIRED)

add_executable(spsc_probe spsc_probe.cpp)
target_link_libraries(spsc_probe PRIVATE bring::bring Threads::Threads)
bring_enable_warnings(spsc_probe)

# Stable entry points for compiler output inspection; no benchmark framework.
add_library(spsc_codegen OBJECT spsc_codegen.cpp)
target_link_libraries(spsc_codegen PRIVATE bring::bring)
bring_enable_warnings(spsc_codegen)

add_library(spmc_codegen OBJECT spmc_codegen.cpp)
target_link_libraries(spmc_codegen PRIVATE bring::bring)
bring_enable_warnings(spmc_codegen)

# Select BRING_PAYLOAD_CASE when compiling this source directly to assembly.
add_library(spsc_payload_codegen OBJECT spsc_payload_codegen.cpp)
target_link_libraries(spsc_payload_codegen PRIVATE bring::bring)
bring_enable_warnings(spsc_payload_codegen)

include(comparisons/block_bounded_queue.cmake)

foreach(target IN ITEMS spsc_compare spsc_compare_diagnostics)
  add_executable(${target} spsc_compare.cpp)
  target_link_libraries(${target} PRIVATE bring::bring Threads::Threads)
  if(TARGET bring_block_bounded_queue)
    target_link_libraries(${target} PRIVATE bring_block_bounded_queue)
  endif()
  bring_enable_warnings(${target})
endforeach()
target_compile_definitions(spsc_compare_diagnostics PRIVATE BRING_SPSC_DIAGNOSTICS=1)

option(BRING_BUILD_COMPARISONS "Build the imported Google Benchmark comparisons" OFF)
if(BRING_BUILD_COMPARISONS)
  include(comparisons/dependencies.cmake)
  add_subdirectory(comparisons)
endif()

include(comparisons/disruptor_worker_pool.cmake)

if(BRING_BUILD_TESTS AND TARGET bring_disruptor_worker_pool)
  add_executable(test_disruptor_work_sharing ../tests/test_disruptor_work_sharing.cpp)
  target_link_libraries(test_disruptor_work_sharing PRIVATE bring::bring bring_disruptor_worker_pool)
  bring_enable_warnings(test_disruptor_work_sharing)
  add_test(NAME test_disruptor_work_sharing COMMAND test_disruptor_work_sharing)
  set_tests_properties(test_disruptor_work_sharing PROPERTIES TIMEOUT 15)
endif()

foreach(target IN ITEMS mpmc_compare mpmc_compare_diagnostics)
  add_executable(${target} mpmc_compare.cpp)
  target_link_libraries(${target} PRIVATE bring::bring Threads::Threads)
  if(TARGET bring_block_bounded_queue)
    target_link_libraries(${target} PRIVATE bring_block_bounded_queue)
  endif()
  if(TARGET bring_disruptor_worker_pool)
    target_link_libraries(${target} PRIVATE bring_disruptor_worker_pool)
  endif()
  bring_enable_warnings(${target})
endforeach()
target_compile_definitions(mpmc_compare_diagnostics PRIVATE BRING_MPMC_DIAGNOSTICS=1)

if(TARGET bring_block_bounded_queue)
  # INVALID concurrency baseline. Build explicitly to measure the two repairs on the pinned upstream header.
  foreach(target IN ITEMS mpmc_compare_unrepaired_invalid mpmc_compare_unrepaired_invalid_diagnostics)
    add_executable(${target} EXCLUDE_FROM_ALL mpmc_compare.cpp)
    target_link_libraries(${target} PRIVATE bring::bring Threads::Threads)
    target_include_directories(${target} SYSTEM PRIVATE "${BRING_BLOCK_BOUNDED_QUEUE_SOURCE_DIR}/src/queue/include")
    target_compile_definitions(${target} PRIVATE BRING_HAS_BLOCK_BOUNDED_QUEUE=1 BRING_BBQ_UNREPAIRED_INVALID=1)
    bring_enable_warnings(${target})
  endforeach()
  target_compile_definitions(mpmc_compare_unrepaired_invalid_diagnostics PRIVATE BRING_MPMC_DIAGNOSTICS=1)
endif()
