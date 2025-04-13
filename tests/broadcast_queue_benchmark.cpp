#include "bring/broadcast_queue.hpp"
#include <atomic>
#include <barrier>
#include <benchmark/benchmark.h>
#include <thread>
#include <vector>

// Utility struct for test data (same as in the test file)
struct TestData
{
    uint64_t sequence_number;
    uint64_t payload[7]; // Make sure size is at least 64 bytes to avoid false sharing
};

// Benchmark for write throughput
static void BM_WriteOnlyThroughput(benchmark::State &state)
{
    constexpr uint64_t BUFFER_SIZE = 16384;
    constexpr uint8_t NUM_SEGMENTS = 4;

    using BenchBuffer = BroadcastQueue<TestData, BUFFER_SIZE, NUM_SEGMENTS>;
    auto buffer = std::make_unique<BenchBuffer>();

    TestData test_data;
    test_data.sequence_number = 0;
    for (size_t j = 0; j < 7; ++j)
    {
        test_data.payload[j] = j;
    }

    for (auto _ : state)
    {
        auto write_guard = buffer->allocate(sizeof(TestData));
        if (write_guard)
        {
            std::memcpy(write_guard->data(), &test_data, sizeof(TestData));
            test_data.sequence_number++;
        }
        else
        {
            // Buffer full, reset buffer to avoid skewing results
            buffer = std::make_unique<BenchBuffer>();
            test_data.sequence_number = 0;
        }
    }

    // Report throughput in MB/s
    state.SetBytesProcessed(state.iterations() * sizeof(TestData));
}

// Benchmark with single writer and multiple readers
static void BM_MultiReaderThroughput(benchmark::State &state)
{
    constexpr uint64_t BUFFER_SIZE = 16384;
    constexpr uint8_t NUM_SEGMENTS = 8;

    const int num_readers = static_cast<int>(state.range(0));

    using BenchBuffer = BroadcastBuffer<BUFFER_SIZE, NUM_SEGMENTS>;
    auto buffer = std::make_unique<BenchBuffer>();

    std::vector<std::atomic<size_t>> received_counts(num_readers);
    for (auto &count : received_counts)
    {
        count.store(0, std::memory_order_relaxed);
    }

    std::atomic<bool> start_benchmark(false);
    std::atomic<bool> stop_readers(false);

    std::barrier sync_point(num_readers + 1); // +1 for the producer

    // Reader threads
    std::vector<std::thread> readers;
    for (int reader_id = 0; reader_id < num_readers; ++reader_id)
    {
        readers.emplace_back(
            [&buffer, reader_id, &received_counts, &start_benchmark, &stop_readers, &sync_point]()
            {
                auto handle = buffer->subscribe(0);

                sync_point.arrive_and_wait(); // Signal ready to the producer

                // Wait for benchmark to start
                while (!start_benchmark.load(std::memory_order_acquire))
                {
                    std::this_thread::yield();
                }

                while (!stop_readers.load(std::memory_order_acquire))
                {
                    if (handle.has_next())
                    {
                        auto entry = handle.next();
                        if (entry)
                        {
                            received_counts[reader_id].fetch_add(1, std::memory_order_relaxed);
                        }
                    }
                    else
                    {
                        std::this_thread::yield();
                    }
                }
            });
    }

    // Wait for all readers to be ready
    sync_point.arrive_and_wait();

    // Start benchmark
    start_benchmark.store(true, std::memory_order_release);

    TestData test_data;
    test_data.sequence_number = 0;
    for (size_t j = 0; j < 7; ++j)
    {
        test_data.payload[j] = j;
    }

    // Run benchmark loop
    for (auto _ : state)
    {
        auto write_guard = buffer->allocate(sizeof(TestData));
        if (write_guard)
        {
            std::memcpy(write_guard->data(), &test_data, sizeof(TestData));
            test_data.sequence_number++;
        }
    }

    // Stop readers and cleanup
    stop_readers.store(true, std::memory_order_release);
    for (auto &reader : readers)
    {
        reader.join();
    }

    // Calculate total messages read
    size_t total_read = 0;
    for (const auto &count : received_counts)
    {
        total_read += count.load(std::memory_order_relaxed);
    }

    // Report throughput in MB/s
    state.SetBytesProcessed(state.iterations() * sizeof(TestData));
    state.counters["TotalRead"] = benchmark::Counter(static_cast<double>(total_read));
    state.counters["ReadPerWriter"] = benchmark::Counter(static_cast<double>(total_read) / state.iterations());
}

// Register benchmarks
BENCHMARK(BM_WriteOnlyThroughput);
BENCHMARK(BM_MultiReaderThroughput)->Arg(1)->Arg(2)->Arg(4)->Arg(8);

BENCHMARK_MAIN();