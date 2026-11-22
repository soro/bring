cmake_minimum_required(VERSION 3.23)

project(
  bring
  VERSION 0.1.0
  DESCRIPTION "Low-latency ring queues and byte buffers"
  LANGUAGES CXX)

include(CTest)
add_subdirectory(cpp)
