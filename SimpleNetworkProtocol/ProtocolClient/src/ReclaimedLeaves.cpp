#include "ReclaimedLeaves.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <map>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "Leaf.hpp"
#include "LocalChange.hpp"
#include "RequestLog.hpp"

namespace FastTransport::TaskQueue {

using FileSystem::Leaf;

std::vector<ReclaimedLeaf> CollectReclaimedLeaves(const Leaf& root, const std::map<std::uint64_t, RequestLog::Request>& requests, std::uint64_t done)
{
    struct Place {
        const Leaf* directory;
        std::string name;
    } __attribute__((aligned(64)));
    // A file may have several.
    std::unordered_map<const Leaf*, std::vector<Place>> places;
    std::deque<const Leaf*> queue { &root };
    while (!queue.empty()) {
        const auto* const directory = queue.front();
        queue.pop_front();
        for (const auto& [name, child] : directory->GetChildren()) {
            if (child->HasServerInode()) {
                places[child.get()].push_back({ .directory = directory, .name = name });
                queue.push_back(child.get());
            }
        }
    }
    // Back in time, to what the server knows.
    std::unordered_map<const Leaf*, std::uint64_t> linkLookups;
    for (auto request = requests.rbegin(); request != requests.rend() && request->first > done; ++request) {
        const auto& change = request->second.change;
        const auto take = [&places](const auto& leaf, const auto& directory, const std::string& name) {
            std::erase_if(places[leaf.get()], [&](const Place& place) { return place.directory == directory.get() && place.name == name; });
        };
        const auto put = [&places, &take](const auto& leaf, const auto& directory, const std::string& name) {
            if (leaf != nullptr) {
                take(leaf, directory, name);
                places[leaf.get()].push_back({ .directory = directory.get(), .name = name });
            }
        };
        switch (change.kind) {
        case LocalChange::Kind::Create:
            places.erase(change.leaf.get());
            break;
        case LocalChange::Kind::Remove:
            put(change.leaf, change.parent, change.name);
            break;
        case LocalChange::Kind::Rename:
            take(change.leaf, change.newParent, change.newName);
            put(change.leaf, change.parent, change.name);
            put(change.replaced, change.newParent, change.newName);
            break;
        case LocalChange::Kind::Link:
            // The server looks whether the new name is there: the old one may be
            // gone already. The lookup comes with the request.
            ++linkLookups[change.leaf.get()];
            break;
        case LocalChange::Kind::SetAttributes:
        case LocalChange::Kind::None:
            break;
        }
    }
    struct Entry {
        const Leaf* leaf;
        const Place* place;
    } __attribute__((aligned(16)));
    std::unordered_map<const Leaf*, std::vector<Entry>> entries;
    std::size_t count = 0;
    // Parents go before their children; the order in a directory does not matter.
    for (const auto& [leaf, names] : places) { // NOLINT(bugprone-nondeterministic-pointer-iteration-order)
        for (const auto& place : names) {
            entries[place.directory].push_back({ .leaf = leaf, .place = &place });
            ++count;
        }
    }

    std::vector<ReclaimedLeaf> leaves;
    leaves.reserve(count);
    // Those with a name already: the lookups go with the first.
    std::unordered_set<const Leaf*> counted;
    queue.push_back(&root);
    while (!queue.empty()) {
        const auto* const directory = queue.front();
        queue.pop_front();
        for (const auto& [leaf, place] : entries[directory]) {
            std::uint64_t lookups = 0;
            if (counted.insert(leaf).second) {
                const auto pending = linkLookups.find(leaf);
                lookups = leaf->GetServerLookups() - std::min(pending != linkLookups.end() ? pending->second : 0, leaf->GetServerLookups());
            }
            leaves.push_back({ .leaf = leaf, .directory = directory, .name = place->name, .lookups = lookups });
            if (leaf->GetType() == std::filesystem::file_type::directory) {
                queue.push_back(leaf);
            }
        }
    }
    return leaves;
}

} // namespace FastTransport::TaskQueue
