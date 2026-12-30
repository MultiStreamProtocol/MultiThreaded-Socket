#include "ServerMessageTypeReadJob.hpp"

#include <memory>

#include "ITaskScheduler.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"

#include "FileSystem/ResponseCopyRangeJob.hpp"
#include "FileSystem/ResponseCreateJob.hpp"
#include "FileSystem/ResponseDirectoryJob.hpp"
#include "FileSystem/ResponseForgetMultiJob.hpp"
#include "FileSystem/ResponseFsyncJob.hpp"
#include "FileSystem/ResponseGetAttrJob.hpp"
#include "FileSystem/ResponseGetXattrJob.hpp"
#include "FileSystem/ResponseHelloJob.hpp"
#include "FileSystem/ResponseLinkJob.hpp"
#include "FileSystem/ResponseLookupJob.hpp"
#include "FileSystem/ResponseMknodJob.hpp"
#include "FileSystem/ResponseOpenDirJob.hpp"
#include "FileSystem/ResponseOpenJob.hpp"
#include "FileSystem/ResponseReadDirJob.hpp"
#include "FileSystem/ResponseReadDirPlusJob.hpp"
#include "FileSystem/ResponseReadFileJob.hpp"
#include "FileSystem/ResponseReadlinkJob.hpp"
#include "FileSystem/ResponseReclaimLeavesJob.hpp"
#include "FileSystem/ResponseReleaseDirJob.hpp"
#include "FileSystem/ResponseReleaseJob.hpp"
#include "FileSystem/ResponseRenameJob.hpp"
#include "FileSystem/ResponseSetAttrJob.hpp"
#include "FileSystem/ResponseSetTimesJob.hpp"
#include "FileSystem/ResponseSetXattrJob.hpp"
#include "FileSystem/ResponseUnlinkJob.hpp"
#include "FileSystem/ResponseWriteJob.hpp"

namespace FastTransport::TaskQueue {

std::unique_ptr<ReadNetworkJob> ServerMessageTypeReadJob::Create(FileTree& fileTree, Message&& messages)
{
    return std::make_unique<ServerMessageTypeReadJob>(fileTree, std::move(messages));
}

std::unique_ptr<ReadNetworkJob> ServerMessageTypeReadJob::CreateNext(Message&& messages)
{
    return Create(GetFileTree(), std::move(messages));
}

bool ServerMessageTypeReadJob::DispatchSideSpecific(MessageType type, Protocol::MessageReader&& reader, ITaskScheduler& scheduler)
{
    switch (type) {
    case MessageType::RequestGetAttr: {
        auto job = std::make_unique<ResponseGetAttrJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestLookup: {
        auto job = std::make_unique<ResponseLookupJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestOpen: {
        auto job = std::make_unique<ResponseOpenJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestOpenDir: {
        auto job = std::make_unique<ResponseOpenDirJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestForgetMulti: {
        auto job = std::make_unique<ResponseForgetMultiJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestRelease: {
        auto job = std::make_unique<ResponseReleaseJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestReleaseDir: {
        auto job = std::make_unique<ResponseReleaseDirJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestRead: {
        auto job = std::make_unique<ResponseReadFileJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestReadDir: {
        auto job = std::make_unique<ResponseReadDirJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestDirectory: {
        auto job = std::make_unique<ResponseDirectoryJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestReadDirPlus: {
        auto job = std::make_unique<ResponseReadDirPlusJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestMknod: {
        auto job = std::make_unique<ResponseMknodJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestLink: {
        auto job = std::make_unique<ResponseLinkJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestCreate: {
        auto job = std::make_unique<ResponseCreateJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestRename: {
        auto job = std::make_unique<ResponseRenameJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestUnlink: {
        auto job = std::make_unique<ResponseUnlinkJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestSetAttr: {
        auto job = std::make_unique<ResponseSetAttrJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestSetTimes: {
        auto job = std::make_unique<ResponseSetTimesJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestGetXattr: {
        auto job = std::make_unique<ResponseGetXattrJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestReadlink: {
        auto job = std::make_unique<ResponseReadlinkJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestSetXattr: {
        auto job = std::make_unique<ResponseSetXattrJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestFsync: {
        auto job = std::make_unique<ResponseFsyncJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestCopyRange: {
        auto job = std::make_unique<ResponseCopyRangeJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestWrite: {
        auto job = std::make_unique<ResponseWriteJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestHello: {
        auto job = std::make_unique<ResponseHelloJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestReclaimLeaves: {
        auto job = std::make_unique<ResponseReclaimLeavesJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestReclaimRename: {
        auto job = std::make_unique<ResponseReclaimRenameJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    case MessageType::RequestReclaimFiles: {
        auto job = std::make_unique<ResponseReclaimFilesJob>();
        job->InitReader(std::move(reader));
        scheduler.Schedule(std::move(job));
        return true;
    }
    default:
        return false;
    }
}

} // namespace FastTransport::TaskQueue
