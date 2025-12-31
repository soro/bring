#include <benchmark/benchmark.h>
#include <thread>
#include <vector>
#include <atomic>
#include <barrier>
#include <memory>
#include <cstring>
#include <pthread.h>

#if defined(__x86_64__) || defined(_M_X64)
    #include <immintrin.h>
    #define CPU_PAUSE() _mm_pause()
#else
    #define CPU_PAUSE() 
#endif

// Helper to pin thread to a specific core
inline void pin_thread(int core_id) {
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core_id, &cpuset);
    pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
}

#include "disruptor4cpp/disruptor4cpp.h"
#include "disruptor4cpp/wait_strategies/busy_spin_wait_strategy.h"

using namespace disruptor4cpp;

struct TestData {
    uint64_t sequence_number;
    uint64_t payload[7];
};

static constexpr size_t QUEUE_SIZE = 16384;

// Use busy_spin_wait_strategy to match Optimized V2's pure spin
using DisruptorBuffer = ring_buffer<TestData, QUEUE_SIZE, busy_spin_wait_strategy, producer_type::single>;

void BM_Disruptor_WriteOnly(benchmark::State& state) {
    pin_thread(0);
    auto buffer = std::make_unique<DisruptorBuffer>();
    TestData test_data;
    test_data.sequence_number = 0;

    for (auto _ : state) {
        int64_t seq = buffer->next();
        (*buffer)[seq] = test_data;
        buffer->publish(seq);
        test_data.sequence_number++;
    }
    state.SetBytesProcessed(state.iterations() * sizeof(TestData));
}

void BM_Disruptor_MultiReader(benchmark::State& state) {
    pin_thread(0); // Writer on Core 0
    const int num_readers = static_cast<int>(state.range(0));
    auto buffer = std::make_unique<DisruptorBuffer>();
    
    std::vector<std::shared_ptr<sequence>> reader_sequences;
    for (int i = 0; i < num_readers; ++i) {
        reader_sequences.push_back(std::make_shared<sequence>());
    }
    
    std::vector<sequence*> gating_sequences;
    for (auto& seq : reader_sequences) gating_sequences.push_back(seq.get());
    buffer->add_gating_sequences(gating_sequences);

    std::vector<std::atomic<size_t>> received_counts(num_readers);
    for (auto &count : received_counts) count.store(0, std::memory_order_relaxed);

    std::atomic<bool> start_benchmark(false);
    std::atomic<bool> stop_readers(false);
    std::barrier sync_point(num_readers + 1);

    auto barrier = buffer->new_barrier(); 

    std::vector<std::thread> readers;
    for (int i = 0; i < num_readers; ++i) {
        readers.emplace_back([&, i]() {
            // Mapping: (i < 7) ? (i+1)*2 : 3
            int core;
            if (i < 7) {
                core = (i + 1) * 2; 
            } else {
                core = 3 + (i - 7) * 2; // Should map index 7 to core 3
            }
            pin_thread(core);
            
            int64_t next_sequence = 0;
            auto& my_sequence = *reader_sequences[i];
            
            sync_point.arrive_and_wait();
            
            // Wait for start signal (Pure Spin)
            while (!start_benchmark.load(std::memory_order_acquire)) CPU_PAUSE();

            while (!stop_readers.load(std::memory_order_acquire)) {
                try {
                    // barrier->wait_for uses the strategy (busy_spin)
                    int64_t available_sequence = barrier->wait_for(next_sequence);
                    if (available_sequence >= next_sequence) {
                        while (next_sequence <= available_sequence) {
                            const auto& data = (*buffer)[next_sequence];
                            (void)data;
                            received_counts[i].fetch_add(1, std::memory_order_relaxed);
                            next_sequence++;
                        }
                        my_sequence.set(available_sequence);
                    }
                } catch (...) {
                    // Ignore alerts
                }
            }
        });
    }

    sync_point.arrive_and_wait();
    start_benchmark.store(true, std::memory_order_release);

    TestData test_data;
    test_data.sequence_number = 0;

    for (auto _ : state) {
        int64_t seq = buffer->next(); 
        (*buffer)[seq] = test_data;
        buffer->publish(seq);
        test_data.sequence_number++;
    }

    stop_readers.store(true, std::memory_order_release);
    barrier->alert(); 
    
    for (auto &t : readers) t.join();

    size_t total_read = 0;
    for (const auto &c : received_counts) total_read += c.load(std::memory_order_relaxed);

    state.SetBytesProcessed(state.iterations() * sizeof(TestData));
    state.counters["ReadPerWriter"] = benchmark::Counter(static_cast<double>(total_read) / state.iterations());
}

BENCHMARK(BM_Disruptor_WriteOnly)->MinTime(5.0);
BENCHMARK(BM_Disruptor_MultiReader)->Range(1, 8)->UseRealTime()->MinTime(5.0);

BENCHMARK_MAIN();