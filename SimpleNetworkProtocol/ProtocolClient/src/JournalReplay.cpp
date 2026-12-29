#include "JournalReplay.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <fuse3/fuse_lowlevel.h>
#include <iterator>
#include <string>
#include <vector>

#include "ChangeJournal.hpp"
#include "FileSystem/RequestWriteJob.hpp"
#include "Logger.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "RemoteFileHandle.hpp"
#include "RequestLog.hpp"

namespace FastTransport::TaskQueue {

JournalReplay::JournalReplay(const ChangeJournal::Unfinished& unfinished)
    : _client(unfinished.client)
{
    for (const auto& record : unfinished.records) {
        _records.emplace(record.request, record);
        if (RequestLog::TypeOf(record.content) == MessageType::RequestLink && !record.context.places.empty()) {
            _links.emplace(record.context.places.back().inode, record.context);
        }
    }
}

bool JournalReplay::Continue(std::uint64_t done, std::uint64_t begun, const Send& send)
{
    for (const auto& [request, record] : _records) {
        if (record.context.renamedParent != 0 && (request <= done ? record.context.renameWaits : request <= begun)) {
            _renames.emplace(request, record);
        }
    }
    _records.erase(_records.begin(), _records.upper_bound(done));
    if (_records.empty()) {
        return true;
    }
    LOGGER() << "[JournalReplay] " << "changes an earlier client left: " << _records.size();
    std::size_t count = 0;
    std::size_t bytes = 0;
    for (const auto& [request, record] : _records) {
        if (count == MaxRecords || bytes >= MaxBytes) {
            break;
        }
        ++count;
        const std::size_t size = record.content.size() + record.data.size;
        bytes += size;
        // Just before it: the places are those at this moment, after the
        // changes that were sent before.
        SendContext(record.context, send);
        send(request | Protocol::MessageWriter::RepeatedBit, size, [&record](Protocol::MessageWriter& writer) {
            if (record.data.size != 0) {
                RequestWriteJob::Repeat(writer, record.content, record.data);
            } else {
                writer.write(record.content.data(), record.content.size());
            }
        });
        if (record.context.createdInode != 0) {
            _created.insert(record.context.createdInode);
        }
        if (record.context.createdFile != FileSystem::RemoteFileId::Invalid) {
            _files.insert(record.context.createdFile);
        }
    }
    return false;
}

void JournalReplay::NoteServerRestarted()
{
    _places.clear();
    _created.clear();
    _files.clear();
}

// Calls itself only for places that were not sent yet, so it ends.
void JournalReplay::SendContext(const JournalContext& context, const Send& send) // NOLINT(misc-no-recursion)
{
    std::vector<const JournalContext::Place*> places;
    std::size_t bytes = sizeof(MessageType) + sizeof(std::uint32_t);
    std::vector<const ChangeJournal::Record*> renames;
    std::vector<const JournalContext*> links;
    for (const auto& place : context.places) {
        if (!_created.contains(place.inode) && _places.emplace(place.inode, place.parent, place.name).second) {
            places.push_back(&place);
            const auto [first, last] = _links.equal_range(place.inode);
            std::ranges::transform(first, last, std::back_inserter(links), [](const auto& link) { return &link.second; });
            for (const auto& [request, rename] : _renames) {
                if (rename.context.renamedParent == place.parent && rename.context.renamedName == place.name) {
                    renames.push_back(&rename);
                }
            }
            constexpr std::size_t Fixed = 64;
            bytes += place.name.size() + Fixed;
        }
    }
    if (!places.empty()) {
        send(0, bytes, [&places](Protocol::MessageWriter& writer) {
            writer << MessageType::RequestReclaimLeaves;
            writer << static_cast<std::uint32_t>(places.size());
            for (const auto* place : places) {
                writer << place->inode;
                writer << place->parent;
                writer << std::uint64_t { 1 }; // lookups: the server forgets the client in the end
                writer << place->kind;
                writer << place->name;
            }
        });
    }
    for (const auto* rename : renames) {
        // It names the new directory too.
        SendContext(rename->context, send);
        SendReclaimedRename(*rename, send);
    }
    for (const auto* link : links) {
        SendContext(*link, send);
    }
    if (context.file != FileSystem::RemoteFileId::Invalid && _files.insert(context.file).second) {
        constexpr std::size_t MostBytes = 64;
        send(0, MostBytes, [&context](Protocol::MessageWriter& writer) {
            writer << MessageType::RequestReclaimFiles;
            writer << std::uint32_t { 1 };
            writer << context.file;
            writer << context.fileInode;
            writer << O_WRONLY;
            writer << std::uint8_t { 0 };
        });
    }
}

// The server looks at the disk whether it was done.
void JournalReplay::SendReclaimedRename(const ChangeJournal::Record& rename, const Send& send)
{
    send(0, rename.content.size(), [&content = rename.content](Protocol::MessageWriter& writer) {
        writer << MessageType::RequestReclaimRename;
        writer.write(&content[sizeof(MessageType)], content.size() - sizeof(MessageType));
    });
}

void JournalReplay::NoteAnswer(std::uint64_t request, Protocol::MessageReader& reader) const
{
    const auto record = _records.find(request);
    if (record == _records.end()) {
        return;
    }
    // As the jobs that take these answers read them.
    std::uint64_t ignored = 0;
    std::string name;
    std::string newName;
    int error = 0;
    reader >> ignored;
    switch (RequestLog::TypeOf(record->second.content)) {
    case MessageType::RequestCreate:
    case MessageType::RequestLink:
    case MessageType::RequestMknod:
    case MessageType::RequestUnlink:
        reader >> ignored;
        reader >> name;
        break;
    case MessageType::RequestRename: {
        std::uint32_t flags = 0;
        reader >> ignored;
        reader >> name;
        reader >> ignored;
        reader >> newName;
        reader >> flags;
        break;
    }
    default: // write, setattr
        if (!record->second.context.places.empty()) {
            name = record->second.context.places.back().name;
        }
        break;
    }
    reader >> error;
    if (error != 0) {
        LOGGER() << "[JournalReplay] " << "the server refused a change an earlier client had confirmed"
                 << " request: " << request
                 << " name: " << name
                 << " new name: " << newName
                 << " error: " << error;
    }
}

} // namespace FastTransport::TaskQueue
