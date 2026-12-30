#include "ClientMessageTypeReadJob.hpp"

#include <cstdint>
#include <memory>

#include "IClientTaskScheduler.hpp"
#include "ITaskScheduler.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"

#include "FileSystem/NotifyInvalAllJob.hpp"
#include "FileSystem/NotifyInvalEntryJob.hpp"
#include "FileSystem/NotifyInvalInodeJob.hpp"
#include "FileSystem/NotifySessionJob.hpp"
#include "FileSystem/ResponseCopyRangeInJob.hpp"
#include "FileSystem/ResponseCreateInJob.hpp"
#include "FileSystem/ResponseDirectoryInJob.hpp"
#include "FileSystem/ResponseForgetMultiInJob.hpp"
#include "FileSystem/ResponseFsyncInJob.hpp"
#include "FileSystem/ResponseGetAttrInJob.hpp"
#include "FileSystem/ResponseGetXattrInJob.hpp"
#include "FileSystem/ResponseLookupInJob.hpp"
#include "FileSystem/ResponseOpenDirInJob.hpp"
#include "FileSystem/ResponseOpenInJob.hpp"
#include "FileSystem/ResponseReadDirInJob.hpp"
#include "FileSystem/ResponseReadDirPlusInJob.hpp"
#include "FileSystem/ResponseReadFileInJob.hpp"
#include "FileSystem/ResponseReadlinkInJob.hpp"
#include "FileSystem/ResponseReleaseDirInJob.hpp"
#include "FileSystem/ResponseReleaseInJob.hpp"
#include "FileSystem/ResponseRenameInJob.hpp"
#include "FileSystem/ResponseSetXattrInJob.hpp"
#include "FileSystem/ResponseUnlinkInJob.hpp"
#include "FileSystem/ResponseWriteInJob.hpp"

namespace FastTransport::TaskQueue {

std::unique_ptr<ReadNetworkJob> ClientMessageTypeReadJob::Create(FileTree& fileTree, Message&& messages)
{
    return std::make_unique<ClientMessageTypeReadJob>(fileTree, std::move(messages));
}

std::unique_ptr<ReadNetworkJob> ClientMessageTypeReadJob::CreateNext(Message&& messages)
{
    return Create(GetFileTree(), std::move(messages));
}

bool ClientMessageTypeReadJob::DispatchSideSpecific(MessageType type, Protocol::MessageReader&& reader, ITaskScheduler& scheduler)
{
    switch (type) {
    case MessageType::ResponseGetAttr: {
        auto job = std::make_unique<ResponseGetAttrInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseLookup: {
        auto job = std::make_unique<ResponseLookupInJob>(ResponseLookupInJob::NotFound::CacheNegative);
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseMknod: {
        auto job = std::make_unique<ResponseLookupInJob>(ResponseLookupInJob::NotFound::Error);
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseOpen: {
        auto job = std::make_unique<ResponseOpenInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseOpenDir: {
        auto job = std::make_unique<ResponseOpenDirInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseForgetMulti: {
        auto job = std::make_unique<ResponseForgetMultiInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseRelease: {
        auto job = std::make_unique<ResponseReleaseInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseReleaseDir: {
        auto job = std::make_unique<ResponseReleaseDirInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseRead: {
        auto job = std::make_unique<ResponseReadFileInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseReadDir: {
        auto job = std::make_unique<ResponseReadDirInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseDirectory: {
        auto job = std::make_unique<ResponseDirectoryInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseReadDirPlus: {
        auto job = std::make_unique<ResponseReadDirPlusInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::NotifyInvalInode: {
        auto job = std::make_unique<NotifyInvalInodeJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::NotifyInvalEntry: {
        auto job = std::make_unique<NotifyInvalEntryJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::NotifyInvalAll: {
        auto job = std::make_unique<NotifyInvalAllJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseCreate: {
        auto job = std::make_unique<ResponseCreateInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseRename: {
        auto job = std::make_unique<ResponseRenameInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseUnlink: {
        auto job = std::make_unique<ResponseUnlinkInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseGetXattr: {
        auto job = std::make_unique<ResponseGetXattrInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseReadlink: {
        auto job = std::make_unique<ResponseReadlinkInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseSetXattr: {
        auto job = std::make_unique<ResponseSetXattrInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseFsync: {
        auto job = std::make_unique<ResponseFsyncInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseCopyRange: {
        auto job = std::make_unique<ResponseCopyRangeInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::ResponseWrite: {
        auto job = std::make_unique<ResponseWriteInJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::NotifySession: {
        auto job = std::make_unique<NotifySessionJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    default:
        return false;
    }
}

void ClientMessageTypeReadJob::OnUnknownMessage(std::uint64_t messageId, ITaskScheduler& scheduler)
{
    dynamic_cast<IClientTaskScheduler&>(scheduler).FailRequest(messageId);
}

} // namespace FastTransport::TaskQueue
