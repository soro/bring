#include "bring/optimized_broadcast_queue_2.hpp"
#include "benchmark_common.hpp"

// Define the queue type
using BenchQueue = BroadcastQueue<TestData, 16384, 4>;

static void BM_Optimized2_WriteOnly(benchmark::State& state) {
    BM_WriteOnlyThroughput<BenchQueue>(state);
}

static void BM_Optimized2_MultiReader(benchmark::State& state) {
    BM_MultiReaderThroughput<BenchQueue>(state);
}

BENCHMARK(BM_Optimized2_WriteOnly);
BENCHMARK(BM_Optimized2_MultiReader)->Range(1, 8)->UseRealTime();

BENCHMARK_MAIN();
