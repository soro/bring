cmake_minimum_required(VERSION 3.23)

if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  project(
    bring
    VERSION 0.1.0
    DESCRIPTION "Header-only C++ ring queues and byte buffers"
    LANGUAGES CXX)
endif()

include(CMakePackageConfigHelpers)
include(GNUInstallDirs)

option(BRING_BUILD_TESTS "Build bring unit tests" ${PROJECT_IS_TOP_LEVEL})
option(BRING_ENABLE_WARNINGS "Enable warnings for bring development targets" ${PROJECT_IS_TOP_LEVEL})

add_library(bring INTERFACE)
add_library(bring::bring ALIAS bring)

target_compile_features(bring INTERFACE cxx_std_23)
target_include_directories(
  bring
  INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/implementations/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)

function(bring_enable_warnings target)
  if(NOT BRING_ENABLE_WARNINGS)
    return()
  endif()

  target_compile_options(
    ${target}
    PRIVATE
      $<$<CXX_COMPILER_ID:MSVC>:/W4>
      $<$<COMPILE_LANG_AND_ID:CXX,AppleClang,Clang,GNU>:-Wall;-Wextra;-Wpedantic>)
endfunction()

install(
  TARGETS bring
  EXPORT bringTargets)

install(
  DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}/implementations/include/
  DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})

configure_package_config_file(
  ${CMAKE_CURRENT_SOURCE_DIR}/cmake/bringConfig.cmake.in
  ${CMAKE_CURRENT_BINARY_DIR}/bringConfig.cmake
  INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/bring)

write_basic_package_version_file(
  ${CMAKE_CURRENT_BINARY_DIR}/bringConfigVersion.cmake
  VERSION ${PROJECT_VERSION}
  COMPATIBILITY SameMajorVersion)

install(
  EXPORT bringTargets
  NAMESPACE bring::
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/bring)

install(
  FILES
    ${CMAKE_CURRENT_BINARY_DIR}/bringConfig.cmake
    ${CMAKE_CURRENT_BINARY_DIR}/bringConfigVersion.cmake
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/bring)

include(CTest)

if(BRING_BUILD_TESTS)
  enable_testing()
  add_subdirectory(tests)
endif()

option(BRING_BUILD_BENCHMARKS "Build standalone queue and byte-buffer benchmarks" OFF)
if(BRING_BUILD_BENCHMARKS)
  add_subdirectory(benchmarks)
endif()
