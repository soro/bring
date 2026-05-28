cxx_library(
    name = "bring",
    exported_headers = {
        "bring/optimized_broadcast_buffer.hpp": "include/bring/optimized_broadcast_buffer.hpp",
        "bring/optimized_broadcast_queue.hpp": "include/bring/optimized_broadcast_queue.hpp",
        "bring/optimized_broadcast_queue_2.hpp": "include/bring/optimized_broadcast_queue_2.hpp",
    },
    header_namespace = "",
    visibility = ["PUBLIC"],
)

cxx_binary(
    name = "header_smoke",
    srcs = ["tests/test_header_smoke.cpp"],
    compiler_flags = ["-std=c++23"],
    deps = [":bring"],
)
