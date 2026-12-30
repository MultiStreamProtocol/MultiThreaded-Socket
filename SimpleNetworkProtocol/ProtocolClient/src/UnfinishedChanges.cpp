#include "UnfinishedChanges.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <set>
#include <span>
#include <string>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <system_error>
#include <unistd.h>
#include <utility>
#include <vector>

#include "JournalFormat.hpp"
#include "Logger.hpp"

namespace FastTransport::TaskQueue {

using namespace JournalFormat; // NOLINT(google-build-using-namespace)

namespace {
    // Null if it is empty or cannot be read.
    std::shared_ptr<const std::span<const std::byte>> MapFile(const std::filesystem::path& file)
    {
        const int descriptor = open(file.c_str(), O_RDONLY | O_CLOEXEC); // NOLINT(bugprone-signed-bitwise, hicpp-vararg, cppcoreguidelines-pro-type-vararg)
        struct stat status {};
        void* memory = MAP_FAILED; // NOLINT(cppcoreguidelines-pro-type-cstyle-cast, performance-no-int-to-ptr)
        if (descriptor >= 0 && fstat(descriptor, &status) == 0 && status.st_size > 0) {
            memory = mmap(nullptr, static_cast<std::size_t>(status.st_size), PROT_READ, MAP_SHARED, descriptor, 0);
        }
        if (descriptor >= 0) {
            close(descriptor);
        }
        if (memory == MAP_FAILED) { // NOLINT(cppcoreguidelines-pro-type-cstyle-cast, performance-no-int-to-ptr)
            return nullptr;
        }
        auto* const bytes = new std::span<const std::byte>(static_cast<const std::byte*>(memory), static_cast<std::size_t>(status.st_size)); // NOLINT(cppcoreguidelines-owning-memory)
        return { bytes, [memory](const auto* mapped) {
                    munmap(memory, mapped->size());
                    delete mapped; // NOLINT(cppcoreguidelines-owning-memory)
                } };
    }
} // namespace

UnfinishedChanges::UnfinishedChanges(std::filesystem::path cacheFolder, const BootId& boot)
    : _cacheFolder(std::move(cacheFolder))
    , _boot(boot)
{
}

std::uint64_t UnfinishedChanges::Read(const std::filesystem::path& directory)
{
    std::uint64_t lastSequence = 0;
    std::vector<std::pair<std::uint64_t, std::filesystem::path>> files;
    for (const auto& entry : std::filesystem::directory_iterator(directory)) {
        const std::string name = entry.path().filename();
        if (!name.empty() && std::ranges::all_of(name, [](char symbol) { return symbol >= '0' && symbol <= '9'; })) {
            files.emplace_back(0, entry.path());
            lastSequence = std::max<std::uint64_t>(lastSequence, std::stoull(name));
        }
    }
    for (auto& [sequence, file] : files) {
        SegmentHeader header {};
        std::ifstream(file, std::ios::binary).read(reinterpret_cast<char*>(&header), sizeof(header)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
        sequence = header.magic == Magic ? header.sequence : 0;
        lastSequence = std::max(lastSequence, sequence);
    }
    std::ranges::sort(files);
    for (const auto& [sequence, file] : files) {
        ReadFile(file);
    }
    return lastSequence;
}

bool UnfinishedChanges::FindData(Record& record, const std::string& name, std::uint64_t offset, std::uint64_t size) const
{
    const auto path = _cacheFolder / name;
    std::error_code error;
    const std::uintmax_t end = std::filesystem::path(name).filename() == name ? std::filesystem::file_size(path, error) : 0;
    if (error || offset > end || size > end - offset) {
        LOGGER() << "[ChangeJournal] " << "a write is lost, its data is not in the cache file " << name << " offset: " << offset << " size: " << size;
        return false;
    }
    record.data = { .file = path, .offset = static_cast<off_t>(offset), .size = size };
    return true;
}

void UnfinishedChanges::ReadFile(const std::filesystem::path& file)
{
    const auto mapped = MapFile(file);
    const std::span<const std::byte> all = mapped == nullptr ? std::span<const std::byte>() : *mapped;
    const auto header = Decoder(all).Get<SegmentHeader>();
    const bool lost = header.boot != _boot && header.closed == 0;
    std::vector<Record> records;
    std::set<std::filesystem::path> needed;
    if (header.magic == Magic) {
        std::size_t offset = FirstRecord;
        while (offset + sizeof(RecordHeader) <= all.size()) {
            const auto record = Decoder(all.subspan(offset)).Get<RecordHeader>();
            const std::size_t left = all.size() - offset - sizeof(RecordHeader);
            if ((record.state != Waiting && record.state != Done) || record.contextSize > left || record.nameSize > left - record.contextSize || record.contentSize > left - record.contextSize - record.nameSize) {
                break;
            }
            const auto context = all.subspan(offset + sizeof(RecordHeader), record.contextSize);
            const std::string name = Decoder(all.subspan(offset + sizeof(RecordHeader) + record.contextSize, record.nameSize)).GetString(record.nameSize);
            const auto content = all.subspan(offset + sizeof(RecordHeader) + record.contextSize + record.nameSize, record.contentSize);
            if (Record read { .context = {}, .request = record.request, .content = content, .file = mapped, .data = {} };
                record.state == Waiting && Decode(context, read.context) && (lost || name.empty() || FindData(read, name, record.dataOffset, record.dataSize))) {
                records.push_back(std::move(read));
                if (!name.empty()) {
                    needed.insert(name);
                }
            }
            offset += Align(sizeof(RecordHeader) + record.contextSize + record.nameSize + record.contentSize);
        }
    } else {
        LOGGER() << "[ChangeJournal] " << "not a journal of this version, deleted: " << file;
    }
    if (lost && !records.empty()) {
        // Parts of it may never have reached the disk.
        LOGGER() << "[ChangeJournal] " << "the system went down with changes the server did not have, lost: " << records.size();
    }
    if (lost || records.empty()) {
        std::error_code ignored;
        std::filesystem::remove(file, ignored);
        return;
    }
    auto client = std::ranges::find_if(_clients, [&](const auto& other) { return other.client == header.client; });
    if (client == _clients.end()) {
        _clients.push_back({ .client = header.client, .share = header.share, .records = {}, .files = {}, .cacheFiles = {} });
        client = std::prev(_clients.end());
    }
    client->files.push_back(file);
    client->cacheFiles.merge(needed);
    std::ranges::move(records, std::back_inserter(client->records));
}

void UnfinishedChanges::Drop(std::uint64_t client)
{
    std::erase_if(_clients, [this, client](const auto& unfinished) {
        if (unfinished.client != client) {
            return false;
        }
        for (const auto& file : unfinished.files) {
            std::error_code ignored;
            std::filesystem::remove(file, ignored);
        }
        for (const auto& name : unfinished.cacheFiles) {
            std::error_code ignored;
            std::filesystem::remove(_cacheFolder / name, ignored);
        }
        return true;
    });
}

std::set<std::filesystem::path> UnfinishedChanges::GetCacheFiles() const
{
    std::set<std::filesystem::path> names;
    for (const auto& unfinished : _clients) {
        names.insert(unfinished.cacheFiles.begin(), unfinished.cacheFiles.end());
    }
    return names;
}

} // namespace FastTransport::TaskQueue
