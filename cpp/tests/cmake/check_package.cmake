cmake_minimum_required(VERSION 3.23)

string(RANDOM LENGTH 12 ALPHABET "0123456789abcdef" id)
set(work "${CMAKE_CURRENT_BINARY_DIR}/package-test-${id}")
set(configure "${CMAKE_COMMAND}" -G "${generator}" "-DCMAKE_CXX_COMPILER=${compiler}"
  -DCMAKE_INSTALL_INCLUDEDIR=include -DCMAKE_INSTALL_LIBDIR=lib -DCMAKE_INSTALL_DATADIR=share)
if(platform)
  list(APPEND configure -A "${platform}")
endif()
if(toolset)
  list(APPEND configure -T "${toolset}")
endif()
if(toolchain)
  list(APPEND configure "-DCMAKE_TOOLCHAIN_FILE=${toolchain}")
endif()

# Exercise the files that ship in the C++ package. Its parent contains no
# Bring sources or licenses from the multilingual repository.
set(checkout "${work}/source")
set(source "${checkout}/cpp")
foreach(entry IN ITEMS CMakeLists.txt cmake include tests README.md LICENSE LICENSE-MIT LICENSE-APACHE)
  # An in-source CMake build places this test's working directory inside tests/.
  file(COPY "${bring_source}/${entry}" DESTINATION "${source}"
    PATTERN "package-test-*" EXCLUDE PATTERN "CMakeFiles" EXCLUDE)
endforeach()

set(consumer ${configure} -S "${CMAKE_CURRENT_LIST_DIR}" "-Dbring_version=${bring_version}")
set(embed ${consumer} -B "${work}/embedded" "-Dbring_source=${source}")
execute_process(COMMAND ${embed} COMMAND_ERROR_IS_FATAL ANY)
execute_process(COMMAND "${CMAKE_COMMAND}" --build "${work}/embedded" --target consumer
  COMMAND_ERROR_IS_FATAL ANY)
if(gtest_source)
  # Reuse the checkout already available to the outer build. A header-only
  # install must succeed before building any test executables or libraries.
  execute_process(COMMAND ${embed} "-Dgtest_source=${gtest_source}" COMMAND_ERROR_IS_FATAL ANY)
endif()

execute_process(COMMAND ${configure} -S "${source}" -B "${work}/standalone"
  -DBRING_BUILD_TESTS=OFF COMMAND_ERROR_IS_FATAL ANY)

execute_process(COMMAND ${consumer} -B "${work}/fetched" "-Dfetch_checkout=${checkout}"
  COMMAND_ERROR_IS_FATAL ANY)
execute_process(COMMAND "${CMAKE_COMMAND}" --build "${work}/fetched" --config Release --target consumer
  COMMAND_ERROR_IS_FATAL ANY)

foreach(layout IN ITEMS embedded standalone fetched)
  set(prefix "${work}/${layout}-prefix")
  execute_process(COMMAND "${CMAKE_COMMAND}" -E env --unset=DESTDIR
    "${CMAKE_COMMAND}" --install "${work}/${layout}" --config Release --prefix "${prefix}"
    COMMAND_ERROR_IS_FATAL ANY)

  file(GLOB_RECURSE installed RELATIVE "${prefix}" "${prefix}/*")
  if(layout STREQUAL "fetched")
    if(NOT installed MATCHES "^bin/consumer[^/;]*$")
      message(FATAL_ERROR "Expected only the private consumer executable, found: ${installed}")
    endif()
    continue()
  endif()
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

  file(RENAME "${prefix}" "${work}/${layout}-relocated")
endforeach()

# Start fresh clients after removing the original source and installation paths.
file(RENAME "${checkout}" "${work}/hidden-source")
foreach(layout IN ITEMS embedded standalone)
  set(client "${work}/${layout}-client")
  execute_process(COMMAND ${consumer} -B "${client}"
    "-DCMAKE_PREFIX_PATH=${work}/${layout}-relocated" COMMAND_ERROR_IS_FATAL ANY)
  execute_process(COMMAND "${CMAKE_COMMAND}" --build "${client}" --config Release --target consumer
    COMMAND_ERROR_IS_FATAL ANY)
  execute_process(COMMAND "${CMAKE_CTEST_COMMAND}" --test-dir "${client}" -C Release --output-on-failure
    COMMAND_ERROR_IS_FATAL ANY)
endforeach()
file(REMOVE_RECURSE "${work}")
