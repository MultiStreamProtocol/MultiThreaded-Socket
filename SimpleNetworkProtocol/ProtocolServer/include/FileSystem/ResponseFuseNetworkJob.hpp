#pragma once

#include <cstdint>
#include <ctime>
#include <filesystem>
#include <memory>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>

#include "FileTree.hpp"
#include "IPacket.hpp"
#include "Job.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageWriter.hpp"

namespace FastTransport::TaskQueue {

class RequestProgress;

class ResponseFuseNetworkJob : public Job {
protected:
    using Message = Protocol::IPacket::List;
    using Writer = Protocol::MessageWriter;
    using Reader = Protocol::MessageReader;
    using FileTree = FileSystem::FileTree;
    using Leaf = FileSystem::Leaf;

public:
    virtual Message ExecuteResponse(std::stop_token stop, Writer& writer, FileTree& fileTree) = 0;

    // Whether the job changes files or directories. Those are counted
    // (RequestProgress), and one that is sent again is told how far it got.
    [[nodiscard]] virtual bool ChangesFiles() const { return false; }
    enum class Repeat : std::uint8_t {
        No,
        // The last run of the server began it, and may have done it or not.
        Maybe,
        // It was done: only the answer is missing.
        Done,
        // So was this one, but not those before it: the client does not know that
        // from GetDone, so the server was not told of what the request made.
        DoneEarly,
    };
    void SetProgress(RequestProgress& progress, Repeat repeat) noexcept
    {
        _progress = &progress;
        _repeat = repeat;
    }
    // How it ended, for RequestProgress.
    [[nodiscard]] int GetResult() const noexcept { return _result; }

    // ExecuteResponse threw. Called again, it answers as if the request were cut: with EIO, and
    // changes nothing more.
    void Refuse() noexcept;

    void InitReader(Reader&& reader);
    Reader& GetReader();
    Message GetFreeReadPackets();
    void Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) override;

protected:
    // By the ID GetINode gave. ServerFiles::GetStaleLeaf if there is none.
    Leaf& GetLeaf(std::uint64_t inode, FileTree& fileTree);
    std::uint64_t GetINode(Leaf& leaf);
    // Writes the tail of a ResponseLookup/ResponseCreate message for `name` in
    // `parent`: the error, then on success the inode and attributes. Takes a
    // kernel lookup reference on the Leaf, which the client's forget releases.
    // With `replace`, a Leaf already in the tree for `name` is dropped first:
    // the name was just created, so that Leaf is stale. Returns the Leaf, or
    // nullptr if the error is not 0.
    // `newInode`: the ID the client chose for the file, if it has none yet; or 0.
    Leaf* WriteEntry(Writer& writer, Leaf& parent, const std::string& name, bool replace, std::uint64_t newInode);
    // The same tail for a file the client knows already: no reference is taken.
    static void WriteKnownEntry(Writer& writer, Leaf& leaf);
    static void WriteAttributes(Writer& writer, std::uint64_t inode, const struct stat& stbuf);
    // The attributes, whether the client may see extended attributes, and where a link leads.
    static void WriteStatus(Writer& writer, std::uint64_t inode, const struct stat& status, const std::filesystem::path& path);
    // The path to reach the file by. For an unlinked file that is one of its
    // open handles, a link in /proc: valid until the next job.
    static std::filesystem::path GetFilePath(const Leaf& leaf);
    // The server leaves the links in the export to the client: following one
    // here would show its target under another name, and could leave the export.
    // GetFilePath is a link itself for an open file without a name, and the
    // root may be one.
    static bool FollowsLinks(const Leaf& leaf);
    static std::filesystem::file_type FileTypeFromMode(mode_t mode);
    // Returns -1 and sets errno, like stat(2).
    static int Stat(const Leaf& leaf, struct stat& stbuf);
    // Gives a new file the exact mode bits (the server's umask must not apply)
    // and, when the server runs as root, the caller's owner. The client tells the
    // application `mtime` before the server has the file.
    static void SetCreatorAttributes(const std::filesystem::path& path, mode_t mode, uid_t uid, gid_t gid, const timespec& mtime);

    [[nodiscard]] RequestProgress* GetProgress() const noexcept { return _progress; }
    [[nodiscard]] bool MayBeDone() const noexcept { return _repeat == Repeat::Maybe; }
    [[nodiscard]] bool IsDone() const noexcept { return _repeat == Repeat::Done || _repeat == Repeat::DoneEarly; }
    [[nodiscard]] bool IsDoneEarly() const noexcept { return _repeat == Repeat::DoneEarly; }
    // How it ended the first time, if IsDone.
    [[nodiscard]] int GetDoneResult() const noexcept;
    int SetResult(int error) noexcept { return _result = error; }

private:
    Reader _reader;
    RequestProgress* _progress = nullptr;
    Repeat _repeat = Repeat::No;
    int _result = 0;
};

} // namespace FastTransport::TaskQueue
