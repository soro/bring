include(FetchContent)

if(BUILD_TESTING)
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
    
    # Add broadcast buffer test executable
    add_executable(broadcast_buffer_test broadcast_buffer_test.cpp)
    target_link_libraries(broadcast_buffer_test
        PRIVATE
        gtest
        gtest_main
        ${PROJECT_NAME}
    )
    
    # Register the test
    add_test(NAME broadcast_buffer_test COMMAND broadcast_buffer_test)
endif()

if(BUILD_BENCHMARKS)
    FetchContent_Declare(
        benchmark
        GIT_REPOSITORY https://github.com/google/benchmark.git
        GIT_TAG v1.8.3 # Use a specific release tag for stability
    )

    # Disable benchmark tests
    #set(BENCHMARK_ENABLE_TESTING OFF CACHE BOOL "Disable benchmark testing" FORCE)

    FetchContent_MakeAvailable(benchmark)
    
    add_executable(broadcast_buffer_benchmark broadcast_buffer_benchmark.cpp)
    target_link_libraries(broadcast_buffer_benchmark
        PRIVATE
        benchmark::benchmark
        ${PROJECT_NAME}
    )
endif()