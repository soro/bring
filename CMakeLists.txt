cmake_minimum_required(VERSION 3.13)

project(bring
  VERSION 0.1
  DESCRIPTION "broadcast ring"
  LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
set(CMAKE_BUILD_TYPE Release)
set(CMAKE_CXX_FLAGS "-Wall -Wextra")
set(CMAKE_CXX_FLAGS_RELEASE "-O3")

add_library(${PROJECT_NAME} INTERFACE)

target_include_directories(${PROJECT_NAME} INTERFACE include)

target_compile_features(${PROJECT_NAME} INTERFACE cxx_std_23)
