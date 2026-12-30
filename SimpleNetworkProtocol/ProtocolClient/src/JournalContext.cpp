#include "JournalContext.hpp"

#include <algorithm>
#include <cstddef>

#include "FileKind.hpp"
#include "FileTree.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"

namespace FastTransport::TaskQueue {

void JournalContext::Need(const FileSystem::Leaf& leaf)
{
    needed = true;
    const auto begin = static_cast<std::ptrdiff_t>(places.size());
    // The neighbours of the last one are often next (FlushTimesJob).
    for (const auto* current = &leaf; current->GetParent() != nullptr && current != lastParent; current = current->GetParent()) {
        const auto* const parent = current->GetParent();
        if (const auto* const tree = leaf.GetTree(); tree != nullptr && parent == tree->GetGoneDirectory()) {
            break; // nobody knows where it is
        }
        places.push_back({
            .inode = current->GetServerInode(),
            .parent = parent->GetParent() == nullptr ? FileSystem::RootInode : parent->GetServerInode(),
            .kind = ToFileKind(current->GetType()),
            .name = current->GetName().native(),
        });
    }
    std::reverse(places.begin() + begin, places.end());
    lastParent = leaf.GetParent();
}

} // namespace FastTransport::TaskQueue
