include(FetchContent)

if(BRING_BUILD_TESTS)
    FetchContent_Declare(
        googletest
        GIT_REPOSITORY https://github.com/google/googletest.git
        GIT_TAG v1.14.0 # Use a specific release tag for stability
    )

    set(GOOGLETEST_CXX_STANDARD ${CMAKE_CXX_STANDARD})

    # For Windows: Prevent gtest from overriding our compiler/linker options
    set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)

    FetchContent_MakeAvailable(googletest)
    
    # Enable testing functionality
    enable_testing()
    
    # Optimized Broadcast Queue Test
    add_executable(test_optimized_broadcast_queue test_optimized_broadcast_queue.cpp)
    target_link_libraries(test_optimized_broadcast_queue
        PRIVATE
        gtest
        gtest_main
        ${PROJECT_NAME}
    )
    add_test(NAME test_optimized_broadcast_queue COMMAND test_optimized_broadcast_queue)

    # Optimized Broadcast Queue 2 Test
    add_executable(test_optimized_broadcast_queue_2 test_optimized_broadcast_queue_2.cpp)
    target_link_libraries(test_optimized_broadcast_queue_2
        PRIVATE
        gtest
        gtest_main
        ${PROJECT_NAME}
    )
    add_test(NAME test_optimized_broadcast_queue_2 COMMAND test_optimized_broadcast_queue_2)

    # Optimized Broadcast Ring Buffer Test
    add_executable(test_optimized_broadcast_buffer test_optimized_broadcast_buffer.cpp)
    target_link_libraries(test_optimized_broadcast_buffer
        PRIVATE
        gtest
        gtest_main
        ${PROJECT_NAME}
    )
    add_test(NAME test_optimized_broadcast_buffer COMMAND test_optimized_broadcast_buffer)
endif()

if(BRING_BUILD_BENCHMARKS)
    FetchContent_Declare(
        benchmark
        GIT_REPOSITORY https://github.com/google/benchmark.git
        GIT_TAG v1.8.3 # Use a specific release tag for stability
    )

    set(BENCHMARK_ENABLE_TESTING OFF CACHE BOOL "Disable benchmark testing" FORCE)

    FetchContent_MakeAvailable(benchmark)
    
    # Optimized Broadcast Queue Benchmark
    add_executable(benchmark_optimized_broadcast_queue benchmark_optimized_broadcast_queue.cpp)
    target_link_libraries(benchmark_optimized_broadcast_queue
        PRIVATE
        benchmark::benchmark
        ${PROJECT_NAME}
    )

    # Optimized Broadcast Queue 2 Benchmark
    add_executable(benchmark_optimized_broadcast_queue_2 benchmark_optimized_broadcast_queue_2.cpp)
    target_link_libraries(benchmark_optimized_broadcast_queue_2
        PRIVATE
        benchmark::benchmark
        ${PROJECT_NAME}
    )

    # Optimized Broadcast Ring Buffer Benchmark
    add_executable(benchmark_optimized_broadcast_buffer benchmark_optimized_broadcast_buffer.cpp)
    target_link_libraries(benchmark_optimized_broadcast_buffer
        PRIVATE
        benchmark::benchmark
        ${PROJECT_NAME}
    )

    # Wait Strategy Benchmark
    add_executable(benchmark_wait_experiment benchmark_wait_experiment.cpp)
    target_link_libraries(benchmark_wait_experiment
        PRIVATE
        benchmark::benchmark
        ${PROJECT_NAME}
    )

    # Disruptor Benchmark
    add_executable(benchmark_disruptor benchmark_disruptor.cpp)
    target_include_directories(benchmark_disruptor PRIVATE ${PROJECT_SOURCE_DIR}/third-party/disruptor4cpp/include)
    target_link_libraries(benchmark_disruptor
        PRIVATE
        benchmark::benchmark
    )
endif()
