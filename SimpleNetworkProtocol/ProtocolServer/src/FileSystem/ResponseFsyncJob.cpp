#include "ResponseFsyncJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <stop_token>

#include "Logger.hpp"
#include "MessageType.hpp"
#include "NativeFile.hpp"
#include "RemoteFileHandle.hpp"
#include "RemoteFileHandleRegistry.hpp"
#include "ResponseFuseNetworkJob.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseFsyncJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

void ResponseFsyncJob::ReadRequest()
{
    auto& reader = GetReader();
    reader >> _request;
    reader >> _clientInode;
    reader >> _clientHandle;
    reader >> _remoteFile;
    reader >> _dataOnly;
    reader >> _needed;
}

ResponseFuseNetworkJob::Message ResponseFsyncJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseFsyncJob::ExecuteResponse");
    const bool bad = GetReader().IsBad();
    const auto handle = bad ? nullptr : fileTree.GetServerFiles().GetRemoteFileHandleRegistry().Acquire(_remoteFile);
    const auto* file = handle != nullptr ? dynamic_cast<const FileSystem::NativeFile*>(handle->file2.get()) : nullptr;
    int error = bad ? EIO : EBADF;
    if (file != nullptr) {
        error = handle->openError != 0 ? handle->openError : file->Sync(_dataOnly);
        if (error == 0) {
            error = file->SyncDirectoryEntry();
        }
    }
    TRACER() << "Execute"
             << " remoteFile: " << _remoteFile
             << " error: " << error;

    writer << MessageType::ResponseFsync;
    writer << _request;
    writer << _clientInode;
    writer << _clientHandle;
    writer << error;
    return {};
}

} // namespace FastTransport::TaskQueue
