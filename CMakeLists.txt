cmake_minimum_required(VERSION 3.14..3.27)

project(bring
  VERSION 0.1
  DESCRIPTION "broadcast ring"
  LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
set(CMAKE_BUILD_TYPE Release)
set(CMAKE_CXX_FLAGS "-Wall -Wextra -std=c++23")
set(CMAKE_CXX_FLAGS_RELEASE "-O3 -DNDEBUG")

add_library(${PROJECT_NAME} INTERFACE)

target_include_directories(${PROJECT_NAME} INTERFACE include)

target_compile_features(${PROJECT_NAME} INTERFACE cxx_std_23)

if(APPLE)
    # Ensure we use libc++ standard library on macOS
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -stdlib=libc++")

    # Find the SDKs and add to the path
    execute_process(
        COMMAND xcrun --show-sdk-path
        OUTPUT_VARIABLE SDKROOT
        OUTPUT_STRIP_TRAILING_WHITESPACE
    )

    # Find Clang's C++ includes
    execute_process(COMMAND xcode-select -p OUTPUT_VARIABLE XCODE_DEVELOPER_DIR OUTPUT_STRIP_TRAILING_WHITESPACE)
    set(CLANG_INCLUDE_DIR "${XCODE_DEVELOPER_DIR}/CommandLineTools/SDKs/MacOSX.sdk/usr/include/c++/v1")
    if(EXISTS "${CLANG_INCLUDE_DIR}")
        include_directories(SYSTEM "${CLANG_INCLUDE_DIR}")
    endif()
endif()

# Add compile options for different compilers
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    add_compile_options(-Wall -Wextra -Wpedantic)
elseif(MSVC)
    add_compile_options(/W4)
endif()

option(BRING_BUILD_TESTS "Build the bring test suite" ON)
option(BRING_BUILD_BENCHMARKS "Build the bring benchmark suite" ON)

# Tests and benchmarks
if(BRING_BUILD_TESTS OR BRING_BUILD_BENCHMARKS)
    # Add the tests directory which has its own CMakeLists.txt
    add_subdirectory(tests)
endif()
