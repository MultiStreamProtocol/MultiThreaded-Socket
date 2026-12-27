#include "EntryName.hpp"

#include <cerrno>
#include <climits>
#include <string_view>

namespace FastTransport::TaskQueue {

int CheckEntryName(std::string_view name) noexcept
{
    if (name.empty() || name == "." || name == ".." || name.contains('/') || name.contains('\0')) {
        return EINVAL;
    }
    // Honest clients send these too, and rely on the error.
    return name.size() > NAME_MAX ? ENAMETOOLONG : 0;
}

} // namespace FastTransport::TaskQueue
