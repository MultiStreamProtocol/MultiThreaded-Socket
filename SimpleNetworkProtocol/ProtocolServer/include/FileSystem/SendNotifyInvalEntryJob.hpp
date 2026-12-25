#pragma once

#include <cstdint>
#include <string>

#include "FileKind.hpp"
#include "InotifyWatcher.hpp"
#include "ResponseFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

class SendNotifyInvalEntryJob : public ResponseFuseNetworkJob {
public:
    SendNotifyInvalEntryJob(FileSystem::WatchEventType eventType, std::uint64_t parentServerInode, std::string name, std::uint64_t serverInode, std::uint64_t size, FileKind kind);
    Message ExecuteResponse(std::stop_token stop, Writer& writer, FileTree& fileTree) override;

private:
    FileSystem::WatchEventType _eventType;
    std::uint64_t _parentServerInode;
    std::string _name;
    std::uint64_t _serverInode;
    std::uint64_t _size;
    FileKind _kind;
};

} // namespace FastTransport::TaskQueue
