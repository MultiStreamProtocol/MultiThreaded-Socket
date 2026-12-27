#include "Job.hpp"

#include <cstdlib>
#include <cxxabi.h>
#include <memory>
#include <string>
#include <typeinfo>

namespace FastTransport::TaskQueue {

namespace {
    struct FreeName {
        void operator()(char* name) const noexcept // NOLINT(fuchsia-overloaded-operator)
        {
            std::free(name); // NOLINT(cppcoreguidelines-no-malloc, hicpp-no-malloc, cppcoreguidelines-owning-memory)
        }
    };
} // namespace

std::string Job::GetName() const
{
    const char* const name = typeid(*this).name();
    int status = 0;
    const std::unique_ptr<char, FreeName> demangled(abi::__cxa_demangle(name, nullptr, nullptr, &status));
    return demangled != nullptr ? demangled.get() : name;
}

} // namespace FastTransport::TaskQueue
