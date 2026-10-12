#include "bring/optimized_broadcast_queue.hpp"
#include "broadcast_adapters.hpp"
#include "broadcast_benchmark.hpp"

using Adapter = broadcast_bench::FactoryQueueAdapter<BroadcastQueue<broadcast_bench::Payload, 16384, 4, 8>>;

static void BM_Optimized_WriteOnly(benchmark::State &state)
{
    broadcast_bench::measure<Adapter>(state, 0);
}
static void BM_Optimized_MultiReader(benchmark::State &state)
{
    broadcast_bench::measure<Adapter>(state, state.range(0));
}
BENCHMARK(BM_Optimized_WriteOnly)->UseManualTime();
BENCHMARK(BM_Optimized_MultiReader)->Apply(broadcast_bench::reader_arguments);
BENCHMARK_MAIN();
