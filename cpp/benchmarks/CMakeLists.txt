find_package(Threads REQUIRED)

add_executable(spsc_probe spsc_probe.cpp)
target_link_libraries(spsc_probe PRIVATE bring::bring Threads::Threads)
bring_enable_warnings(spsc_probe)

# Stable entry points for compiler output inspection; no benchmark framework.
add_library(spsc_codegen OBJECT spsc_codegen.cpp)
target_link_libraries(spsc_codegen PRIVATE bring::bring)
bring_enable_warnings(spsc_codegen)

option(BRING_BUILD_COMPARISONS "Build the imported Google Benchmark comparisons" OFF)
if(BRING_BUILD_COMPARISONS)
  include(comparisons/dependencies.cmake)
  add_subdirectory(comparisons)
endif()
