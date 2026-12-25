#pragma once

#include <chrono>
#include <cstdlib>
#include <string>

namespace FastTransport::Test {

// How long a whole test may take before it counts as hung. SNP_TEST_TIME_SCALE
// multiplies it: the machines of the CI differ in speed almost by two, and a slow
// one is not an error. Not for limits that are what a test checks.
inline std::chrono::steady_clock::duration TimeLimit(std::chrono::seconds limit)
{
    static const int scale = [] {
        const char* const value = std::getenv("SNP_TEST_TIME_SCALE"); // NOLINT(concurrency-mt-unsafe)
        return value != nullptr ? std::stoi(value) : 1;
    }();
    return limit * scale;
}

} // namespace FastTransport::Test
