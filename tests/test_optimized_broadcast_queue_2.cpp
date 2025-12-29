#include "bring/optimized_broadcast_queue_2.hpp"
#include "common_tests.hpp"

// Define the queue type to test
using TestQueue = BroadcastQueue<int, 32, 4>;

using QueueTypes = ::testing::Types<TestQueue>;

INSTANTIATE_TYPED_TEST_SUITE_P(OptimizedBroadcastQueue2, BroadcastQueueTest, QueueTypes);

int main(int argc, char **argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
