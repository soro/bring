#include "bring/optimized_broadcast_queue.hpp"
#include "common_tests.hpp"

// Define the queue type to test
using TestQueue = BroadcastQueue<int, 32, 4>;

using QueueTypes = ::testing::Types<TestQueue>;

INSTANTIATE_TYPED_TEST_SUITE_P(OptimizedBroadcastQueue, BroadcastQueueTest, QueueTypes);

int main(int argc, char **argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
