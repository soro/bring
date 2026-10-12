#include "bring/optimized_broadcast_queue_2.hpp"
#include "broadcast_adapters.hpp"
#include "broadcast_benchmark.hpp"

// This historical template orders block size before reader segment count.
using Adapter = broadcast_bench::GuardQueueAdapter<BroadcastQueue<broadcast_bench::Payload, 16384, 8, 4>>;

static void BM_Optimized2_WriteOnly(benchmark::State &state)
{
    broadcast_bench::measure<Adapter>(state, 0);
}
static void BM_Optimized2_MultiReader(benchmark::State &state)
{
    broadcast_bench::measure<Adapter>(state, state.range(0));
}
BENCHMARK(BM_Optimized2_WriteOnly)->UseManualTime();
BENCHMARK(BM_Optimized2_MultiReader)->Apply(broadcast_bench::reader_arguments);
BENCHMARK_MAIN();
