cmake_minimum_required(VERSION 3.23)

include(cpp/cmake/bringProject.cmake)
project(
  bring
  VERSION ${bring_project_version}
  DESCRIPTION "Low-latency ring queues and byte buffers"
  LANGUAGES CXX)

bring_development_options()
add_subdirectory(cpp)
