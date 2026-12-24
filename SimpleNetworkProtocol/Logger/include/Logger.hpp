#pragma once

#include <array>
#include <chrono>
#include <cstdlib>
#include <format>
#include <iostream> // IWYU pragma: export
#include <memory_resource>
#include <string>
#include <syncstream>

namespace FastTransport::Logger {
class LogHelper;
} // namespace FastTransport::Logger

#define LOGGER \
    if (2 > 1) \
    FastTransport::Logger::LogHelper

// Per-request traces (TRACER in each file). Each line takes a process-wide
// lock and a write(2), which costs more than the requests themselves, so
// they are off unless SNP_TRACE=1, or on in a Debug build unless SNP_TRACE=0.
// A loop that runs once at most: an `if` would take the `else` of the caller.
#define TRACE_LOGGER                                                                           \
    for (bool traceLine = FastTransport::Logger::TraceEnabled(); traceLine; traceLine = false) \
    FastTransport::Logger::LogHelper

namespace FastTransport::Logger {

inline bool TraceEnabled() noexcept
{
    static const bool enabled = [] {
        const char* value = std::getenv("SNP_TRACE"); // NOLINT(concurrency-mt-unsafe): read once
        if (value != nullptr && *value != '\0') {
            return *value != '0';
        }
#ifdef NDEBUG
        return false;
#else
        return true;
#endif
    }();
    return enabled;
}

class LogHelper {
public:
    LogHelper()
        : _memory()
        , _buffer(_memory.data(), _memory.size(), std::pmr::new_delete_resource())
        , _osyncstream(std::cout, std::pmr::polymorphic_allocator<char>(&_buffer))
    {
        // current_zone() costs microseconds per call (more than the rest of a
        // log line), and the zone does not change while the process runs.
        static const std::chrono::time_zone* const zone = std::chrono::current_zone();
        auto now = zone->to_local(std::chrono::system_clock::now());
        _osyncstream << "[" << std::format("{:%Y-%m-%d %H:%M:%S}", now) << "] ";
    }

    ~LogHelper()
    {
        _osyncstream << std::endl; // NOLINT(performance-avoid-endl)
    }

    LogHelper(const LogHelper&) = delete;
    LogHelper(LogHelper&&) = delete;
    LogHelper& operator=(const LogHelper&) = delete;
    LogHelper& operator=(LogHelper&&) = delete;

    template <class T>
    LogHelper& operator<<(T&& value) // NOLINT(fuchsia-overloaded-operator)
    {
        _osyncstream << std::forward<T>(value); // NOLINT(hicpp-no-array-decay, cppcoreguidelines-pro-bounds-array-to-pointer-decay)
        return *this;
    }

private:
    std::array<char, 1024 * sizeof(int)> _memory {};
    std::pmr::monotonic_buffer_resource _buffer;
    std::basic_osyncstream<char, std::char_traits<char>, std::pmr::polymorphic_allocator<char>> _osyncstream;
};
} // namespace FastTransport::Logger
