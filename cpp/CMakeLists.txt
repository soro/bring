cmake_minimum_required(VERSION 3.23)

include(cmake/bringProject.cmake)
project(
  bring
  VERSION ${bring_project_version}
  DESCRIPTION "Header-only C++ ring queues and byte buffers"
  LANGUAGES CXX)

bring_development_options()
include(CMakePackageConfigHelpers)
include(GNUInstallDirs)

add_library(bring INTERFACE)
add_library(bring::bring ALIAS bring)

target_compile_features(bring INTERFACE cxx_std_23)
target_include_directories(
  bring
  INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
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
  DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}/include/
  DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})

install(
  FILES
    "${CMAKE_CURRENT_SOURCE_DIR}/../LICENSE"
    "${CMAKE_CURRENT_SOURCE_DIR}/../LICENSE-APACHE"
    "${CMAKE_CURRENT_SOURCE_DIR}/../LICENSE-MIT"
  DESTINATION ${CMAKE_INSTALL_DATADIR}/licenses/bring)

configure_package_config_file(
  ${CMAKE_CURRENT_SOURCE_DIR}/cmake/bringConfig.cmake.in
  ${CMAKE_CURRENT_BINARY_DIR}/bringConfig.cmake
  INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/bring)

write_basic_package_version_file(
  ${CMAKE_CURRENT_BINARY_DIR}/bringConfigVersion.cmake
  VERSION ${PROJECT_VERSION}
  COMPATIBILITY SameMajorVersion
  ARCH_INDEPENDENT)

install(
  EXPORT bringTargets
  NAMESPACE bring::
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/bring)

install(
  FILES
    ${CMAKE_CURRENT_BINARY_DIR}/bringConfig.cmake
    ${CMAKE_CURRENT_BINARY_DIR}/bringConfigVersion.cmake
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/bring)

if(BRING_BUILD_TESTS AND (NOT DEFINED BUILD_TESTING OR BUILD_TESTING))
  enable_testing()
  add_subdirectory(tests)
endif()

option(BRING_BUILD_DOCS "Enable the bring-docs C++ API reference target" OFF)
if(BRING_BUILD_DOCS)
  find_package(Doxygen REQUIRED COMPONENTS doxygen)
  set(DOXYGEN_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/docs")
  set(DOXYGEN_USE_MDFILE_AS_MAINPAGE "${CMAKE_CURRENT_SOURCE_DIR}/README.md")
  set(DOXYGEN_STRIP_FROM_INC_PATH "${CMAKE_CURRENT_SOURCE_DIR}/include")
  set(DOXYGEN_HIDE_UNDOC_MEMBERS YES)
  set(DOXYGEN_HIDE_UNDOC_CLASSES YES)
  set(DOXYGEN_WARN_IF_UNDOCUMENTED NO)
  set(DOXYGEN_QUIET YES)
  doxygen_add_docs(bring-docs README.md include/bring/queues include/bring/buffers)
endif()
