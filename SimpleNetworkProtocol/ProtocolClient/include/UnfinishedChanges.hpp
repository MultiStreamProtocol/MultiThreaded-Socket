#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <set>
#include <span>
#include <string>
#include <sys/types.h>
#include <vector>

#include "JournalContext.hpp"
#include "JournalFormat.hpp"

namespace FastTransport::TaskQueue {

// The changes earlier clients left in the journal: they ended before the server had
// answered. Main queue only.
class UnfinishedChanges {
public:
    // Data that is in a cache file.
    struct FileData {
        std::filesystem::path file;
        off_t offset = 0;
        std::size_t size = 0; // 0: there is none
    } __attribute__((aligned(64)));
    struct Record {
        JournalContext context;
        std::uint64_t request;
        // Of the file, which is mapped as long as there is a record of it.
        std::span<const std::byte> content;
        std::shared_ptr<const void> file;
        // What the message goes on with, if that is in a cache file.
        FileData data;
    } __attribute__((aligned(128)));
    // Of an earlier client.
    struct Client {
        std::uint64_t client;
        std::uint64_t share;
        std::vector<Record> records;
        std::vector<std::filesystem::path> files;
        // Names in the cache folder.
        std::set<std::filesystem::path> cacheFiles;
    } __attribute__((aligned(128)));

    UnfinishedChanges(std::filesystem::path cacheFolder, const JournalFormat::BootId& boot);

    // Reads the files in `directory`, and deletes those of no use. Returns the highest
    // sequence number and file name, which a new file must not have.
    [[nodiscard]] std::uint64_t Read(const std::filesystem::path& directory);
    [[nodiscard]] const std::vector<Client>& Get() const noexcept { return _clients; }
    // The names of the cache files with their data.
    [[nodiscard]] std::set<std::filesystem::path> GetCacheFiles() const;
    // The changes of `client` are on the server.
    void Drop(std::uint64_t client);

private:
    void ReadFile(const std::filesystem::path& file);
    // False if the cache file `name` has not all of it.
    [[nodiscard]] bool FindData(Record& record, const std::string& name, std::uint64_t offset, std::uint64_t size) const;

    std::filesystem::path _cacheFolder;
    JournalFormat::BootId _boot;
    std::vector<Client> _clients;
};

} // namespace FastTransport::TaskQueue
