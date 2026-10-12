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

foreach(target IN ITEMS spsc_compare spsc_compare_diagnostics)
  add_executable(${target} spsc_compare.cpp)
  target_link_libraries(${target} PRIVATE bring::bring Threads::Threads)
  bring_enable_warnings(${target})
endforeach()
target_compile_definitions(spsc_compare_diagnostics PRIVATE BRING_SPSC_DIAGNOSTICS=1)

option(BRING_BUILD_COMPARISONS "Build the imported Google Benchmark comparisons" OFF)
if(BRING_BUILD_COMPARISONS)
  include(comparisons/dependencies.cmake)
  add_subdirectory(comparisons)
endif()
