cmake_minimum_required(VERSION 3.23)

string(RANDOM LENGTH 12 ALPHABET "0123456789abcdef" id)
set(work "${CMAKE_CURRENT_BINARY_DIR}/package-test-${id}")
set(configure "${CMAKE_COMMAND}" -S "${CMAKE_CURRENT_LIST_DIR}"
  -G "${generator}" "-DCMAKE_CXX_COMPILER=${compiler}")
if(platform)
  list(APPEND configure -A "${platform}")
endif()
if(toolset)
  list(APPEND configure -T "${toolset}")
endif()
if(toolchain)
  list(APPEND configure "-DCMAKE_TOOLCHAIN_FILE=${toolchain}")
endif()

set(embed ${configure} -B "${work}/embedded" "-Dbring_source=${bring_source}"
  "-DCMAKE_INSTALL_PREFIX=${work}/prefix" -DCMAKE_INSTALL_INCLUDEDIR=include
  -DCMAKE_INSTALL_LIBDIR=lib -DCMAKE_INSTALL_DATADIR=share)
execute_process(COMMAND ${embed} COMMAND_ERROR_IS_FATAL ANY)
if(gtest_source)
  # Reuse the checkout already available to the outer build. A header-only
  # install must succeed before building any test executables or libraries.
  execute_process(COMMAND ${embed} "-Dgtest_source=${gtest_source}" COMMAND_ERROR_IS_FATAL ANY)
endif()
execute_process(COMMAND "${CMAKE_COMMAND}" -E env --unset=DESTDIR
  "${CMAKE_COMMAND}" --install "${work}/embedded" COMMAND_ERROR_IS_FATAL ANY)

file(GLOB_RECURSE installed RELATIVE "${work}/prefix" "${work}/prefix/*")
foreach(file IN LISTS installed)
  if(NOT file MATCHES "^(include/bring/|lib/cmake/bring/|share/licenses/bring/)")
    message(FATAL_ERROR "Unexpected installed file: ${file}")
  endif()
endforeach()
foreach(license IN ITEMS LICENSE LICENSE-MIT LICENSE-APACHE)
  if(NOT "share/licenses/bring/${license}" IN_LIST installed)
    message(FATAL_ERROR "Missing installed ${license}")
  endif()
endforeach()

execute_process(COMMAND ${configure} -B "${work}/installed"
  "-Dbring_DIR=${work}/prefix/lib/cmake/bring" "-Dbring_version=${bring_version}"
  COMMAND_ERROR_IS_FATAL ANY)
execute_process(COMMAND "${CMAKE_COMMAND}" --build "${work}/installed" --target consumer
  COMMAND_ERROR_IS_FATAL ANY)
file(REMOVE_RECURSE "${work}")
