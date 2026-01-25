# CMake generated Testfile for 
# Source directory: /home/soro/code/cpp/bring/tests
# Build directory: /home/soro/code/cpp/bring/build_release/tests
# 
# This file includes the relevant testing commands required for 
# testing this directory and lists subdirectories to be tested as well.
add_test(test_optimized_broadcast_queue "/home/soro/code/cpp/bring/build_release/tests/test_optimized_broadcast_queue")
set_tests_properties(test_optimized_broadcast_queue PROPERTIES  _BACKTRACE_TRIPLES "/home/soro/code/cpp/bring/tests/CMakeLists.txt;28;add_test;/home/soro/code/cpp/bring/tests/CMakeLists.txt;0;")
add_test(test_optimized_broadcast_queue_2 "/home/soro/code/cpp/bring/build_release/tests/test_optimized_broadcast_queue_2")
set_tests_properties(test_optimized_broadcast_queue_2 PROPERTIES  _BACKTRACE_TRIPLES "/home/soro/code/cpp/bring/tests/CMakeLists.txt;38;add_test;/home/soro/code/cpp/bring/tests/CMakeLists.txt;0;")
add_test(test_optimized_broadcast_buffer "/home/soro/code/cpp/bring/build_release/tests/test_optimized_broadcast_buffer")
set_tests_properties(test_optimized_broadcast_buffer PROPERTIES  _BACKTRACE_TRIPLES "/home/soro/code/cpp/bring/tests/CMakeLists.txt;48;add_test;/home/soro/code/cpp/bring/tests/CMakeLists.txt;0;")
subdirs("../_deps/googletest-build")
subdirs("../_deps/benchmark-build")
