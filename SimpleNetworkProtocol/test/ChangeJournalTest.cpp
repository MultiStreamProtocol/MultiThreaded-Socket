#include "ChangeJournal.hpp"
#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <ios>
#include <iterator>
#include <memory>
#include <string>
#include <system_error>
#include <vector>

#include "FileTree.hpp"
#include "Inode.hpp"
#include "JournalReplay.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "RemoteFileHandle.hpp"
#include "UDPQueue.hpp"
#include "UnsyncedChanges.hpp"

namespace {

using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::FileSystem::RootInode;
using FastTransport::FileSystem::UnsyncedChanges;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Protocol::UDPQueue;
using FastTransport::TaskQueue::ChangeJournal;
using FastTransport::TaskQueue::JournalContext;
using FastTransport::TaskQueue::JournalReplay;

constexpr std::uint64_t Client = 77;
constexpr std::uint64_t Share = 5;
constexpr auto File = std::bit_cast<RemoteFileId>(std::uint64_t { 3 });

std::filesystem::path MakeDirectoryName()
{
    return std::filesystem::temp_directory_path() / ("journal_" + std::string(testing::UnitTest::GetInstance()->current_test_info()->name()));
}

class ChangeJournalTest : public testing::Test {
protected:
    void SetUp() override { std::filesystem::remove_all(directory); }
    void TearDown() override { std::filesystem::remove_all(directory); }

    [[nodiscard]] std::unique_ptr<ChangeJournal> Open() const
    {
        auto journal = std::make_unique<ChangeJournal>(directory);
        journal->SetOwner(Client, Share);
        return journal;
    }
    [[nodiscard]] std::size_t Files() const
    {
        const auto files = std::filesystem::directory_iterator(directory);
        return static_cast<std::size_t>(std::ranges::count_if(files, [](const auto& entry) { return entry.path().filename() != "lock"; }));
    }

    std::filesystem::path directory = MakeDirectoryName(); // NOLINT(cppcoreguidelines-non-private-member-variables-in-classes,misc-non-private-member-variables-in-classes)
};

std::vector<std::byte> Content(std::uint64_t request, std::size_t size)
{
    std::vector<std::byte> content(size);
    for (std::size_t i = 0; i < size; ++i) {
        content[i] = static_cast<std::byte>(((request * 31) + i) % 251);
    }
    return content;
}

bool Write(ChangeJournal& journal, std::uint64_t request, std::size_t size, const JournalContext& context)
{
    if (!journal.Prepare()) {
        return false;
    }
    const auto place = journal.Add(request, context, size);
    if (place.size() != size) {
        return false;
    }
    std::ranges::copy(Content(request, size), place.begin());
    journal.Commit();
    return true;
}

bool Write(ChangeJournal& journal, std::uint64_t request, std::size_t size)
{
    return Write(journal, request, size, {});
}

// A message JournalReplay sent.
struct Sent {
    std::uint64_t id;
    bool repeated;
    MessageType type;
    std::vector<std::uint64_t> inodes;
    std::vector<std::string> names;
} __attribute__((aligned(64)));

class Server {
public:
    JournalReplay::Send GetSend()
    {
        return [this](std::uint64_t messageId, std::size_t bytes, const std::function<void(MessageWriter&)>& write) {
            MessageWriter writer(UDPQueue::CreateBuffers((bytes / 1000) + 2));
            writer.SetId(messageId);
            write(writer);
            MessageReader reader(writer.GetWritedPackets());
            Sent message { .id = reader.GetId(), .repeated = reader.IsRepeated(), .type = {}, .inodes = {}, .names = {} };
            reader >> message.type;
            if (message.type == MessageType::RequestReclaimLeaves) {
                std::uint32_t count = 0;
                reader >> count;
                for (std::uint32_t i = 0; i < count; ++i) {
                    std::uint64_t inode = 0;
                    std::uint64_t ignored = 0;
                    std::uint8_t isDirectory = 0;
                    std::string name;
                    reader >> inode >> ignored >> ignored >> isDirectory >> name;
                    message.inodes.push_back(inode);
                    message.names.push_back(name);
                }
            }
            messages.push_back(message);
        };
    }
    [[nodiscard]] std::vector<MessageType> Types() const
    {
        std::vector<MessageType> types;
        std::ranges::transform(messages, std::back_inserter(types), &Sent::type);
        return types;
    }

    std::vector<Sent> messages; // NOLINT(misc-non-private-member-variables-in-classes)
};

ChangeJournal::Record MakeRecord(std::uint64_t request, MessageType type)
{
    ChangeJournal::Record record { .context = {}, .request = request, .content = {} };
    MessageWriter writer(UDPQueue::CreateBuffers(2));
    writer << type << std::uint64_t { 0 };
    record.content = writer.CopyWritten();
    return record;
}

ChangeJournal::Unfinished MakeUnfinished(std::vector<ChangeJournal::Record> records)
{
    return { .client = Client, .share = Share, .records = std::move(records), .files = {} };
}

} // namespace

TEST_F(ChangeJournalTest, UnansweredChangesOutliveTheProcess)
{
    FileTree tree("/", "/tmp");
    auto& parent = tree.GetRoot().AddChild("dir", std::filesystem::file_type::directory, 0);
    parent.SetServerInode(10);
    auto& leaf = parent.AddChild("file", std::filesystem::file_type::regular, 0);
    leaf.SetServerInode(11);
    JournalContext context;
    context.Need(leaf);
    context.file = File;
    context.fileInode = 11;
    context.renamedParent = 10;
    context.renamedName = "old";
    context.renameWaits = true;

    auto journal = Open();
    EXPECT_TRUE(Write(*journal, 1, 100));
    EXPECT_TRUE(Write(*journal, 2, 1'000'003, context));
    EXPECT_TRUE(Write(*journal, 5, 0));
    journal->Answered(1);
    EXPECT_EQ(journal->Size(), 2U);
    journal->Abandon(false);
    journal.reset();

    journal = Open();
    ASSERT_EQ(journal->GetUnfinished().size(), 1U);
    const auto& unfinished = journal->GetUnfinished().front();
    EXPECT_EQ(unfinished.client, Client);
    EXPECT_EQ(unfinished.share, Share);
    ASSERT_EQ(unfinished.records.size(), 2U);
    const auto& record = unfinished.records.front();
    EXPECT_EQ(record.request, 2U);
    EXPECT_EQ(record.content, Content(2, 1'000'003));
    ASSERT_EQ(record.context.places.size(), 2U);
    EXPECT_EQ(record.context.places[0].inode, 10U);
    EXPECT_EQ(record.context.places[0].parent, RootInode);
    EXPECT_TRUE(record.context.places[0].directory);
    EXPECT_EQ(record.context.places[1].parent, 10U);
    EXPECT_EQ(record.context.places[1].name, "file");
    EXPECT_FALSE(record.context.places[1].directory);
    EXPECT_EQ(record.context.file, File);
    EXPECT_EQ(record.context.fileInode, 11U);
    EXPECT_EQ(record.context.renamedName, "old");
    EXPECT_TRUE(record.context.renameWaits);

    journal->DropUnfinished(Client);
    EXPECT_TRUE(journal->GetUnfinished().empty());
    EXPECT_EQ(Files(), 0U);
}

// The application was not told yet: nobody counts on it.
TEST_F(ChangeJournalTest, HalfWrittenRecordIsIgnored)
{
    auto journal = Open();
    EXPECT_TRUE(Write(*journal, 1, 100));
    ASSERT_TRUE(journal->Prepare());
    EXPECT_EQ(journal->Add(2, {}, 100).size(), 100U);
    journal->Abandon(false);
    journal.reset();
    journal = Open();
    ASSERT_EQ(journal->GetUnfinished().size(), 1U);
    ASSERT_EQ(journal->GetUnfinished().front().records.size(), 1U);
    EXPECT_EQ(journal->GetUnfinished().front().records.front().request, 1U);
}

// What earlier records left in a file that is used again is not taken for new ones.
TEST_F(ChangeJournalTest, FilesAreUsedAgain)
{
    auto journal = Open();
    for (std::uint64_t request = 1; request <= 300; ++request) {
        ASSERT_TRUE(Write(*journal, request, 500'000));
        if (request > 10) {
            journal->Answered(request - 10);
        }
    }
    EXPECT_LE(Files(), 4U) << "150 MB went through it, 5 MB are left";
    for (std::uint64_t request = 291; request <= 300; ++request) {
        journal->Answered(request);
    }
    EXPECT_EQ(journal->Size(), 0U);
    ASSERT_TRUE(Write(*journal, 301, 50));
    journal->Abandon(false);
    journal.reset();
    journal = Open();
    ASSERT_EQ(journal->GetUnfinished().size(), 1U);
    ASSERT_EQ(journal->GetUnfinished().front().records.size(), 1U);
    EXPECT_EQ(journal->GetUnfinished().front().records.front().content, Content(301, 50));
}

TEST_F(ChangeJournalTest, RecordsKeepTheirOrderAcrossFiles)
{
    auto journal = Open();
    for (std::uint64_t request = 1; request <= 100; ++request) {
        ASSERT_TRUE(Write(*journal, request, 300'000));
    }
    EXPECT_GT(Files(), 3U);
    journal->Abandon(false);
    journal.reset();
    journal = Open();
    const auto& records = journal->GetUnfinished().front().records;
    ASSERT_EQ(records.size(), 100U);
    for (std::uint64_t i = 0; i < 100; ++i) {
        EXPECT_EQ(records[i].request, i + 1);
        EXPECT_EQ(records[i].content, Content(i + 1, 300'000));
    }
}

// Parts of the files may be missing after a crash of the system. After an
// orderly end they are on the disk.
TEST_F(ChangeJournalTest, OnlyAnOrderlyEndSurvivesTheSystem)
{
    auto journal = Open();
    EXPECT_TRUE(Write(*journal, 1, 100));
    journal->Abandon(true);
    journal.reset();
    journal = Open();
    EXPECT_TRUE(journal->GetUnfinished().empty());
    EXPECT_EQ(Files(), 0U);

    EXPECT_TRUE(Write(*journal, 2, 100));
    journal.reset();
    // Another system since: the boot ID follows the four numbers of the header.
    for (const auto& entry : std::filesystem::directory_iterator(directory)) {
        if (entry.path().filename() != "lock") {
            std::fstream file(entry.path(), std::ios::in | std::ios::out | std::ios::binary);
            file.seekp(32);
            file.write("other", 5);
        }
    }
    journal = Open();
    ASSERT_EQ(journal->GetUnfinished().size(), 1U);
    EXPECT_EQ(journal->GetUnfinished().front().records.size(), 1U);
}

TEST_F(ChangeJournalTest, DamagedFilesAreDropped)
{
    std::filesystem::create_directories(directory);
    std::ofstream(directory / "1") << "short";
    std::ofstream(directory / "2") << std::string(100000, 'x');
    auto journal = Open();
    EXPECT_TRUE(journal->GetUnfinished().empty());
    EXPECT_TRUE(Write(*journal, 1, 100));
}

TEST_F(ChangeJournalTest, OneClientPerDirectory)
{
    const auto journal = Open();
    EXPECT_THROW(ChangeJournal { directory }, std::system_error);
}

TEST_F(ChangeJournalTest, NothingIsTakenBeforeTheServerIsKnown)
{
    ChangeJournal journal(directory);
    EXPECT_FALSE(journal.Prepare());
    EXPECT_TRUE(journal.Add(1, {}, 10).empty());
}

// Changes wait for the server then, until there is room again.
TEST_F(ChangeJournalTest, DiskCannotBeWritten)
{
    auto journal = Open();
    std::filesystem::remove_all(directory);
    EXPECT_FALSE(journal->Prepare());
    std::filesystem::create_directories(directory);
    EXPECT_TRUE(Write(*journal, 1, 100));
}

// A change that would be lost with the client waits for the server.
TEST(UnsyncedChangesTest, WithoutJournalChangesWait)
{
    FileTree tree("/", "/tmp");
    auto& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 0);
    UnsyncedChanges changes;
    changes.SetDurable(false);
    EXPECT_FALSE(changes.CanAddOther());
    int replies = 0;
    UnsyncedChanges::Reply reply = [&](int) { ++replies; };
    const auto first = changes.AddWrite(file.shared_from_this(), 0, 10, reply);
    EXPECT_EQ(reply, nullptr) << "the application waits";
    changes.SetDurable(true);
    reply = [&](int) { ++replies; };
    const auto second = changes.AddWrite(file.shared_from_this(), 10, 10, reply);
    EXPECT_NE(reply, nullptr);
    EXPECT_FALSE(changes.TakeConfirmed().has_value()) << "not before its answer";
    auto write = changes.TakeWrite(first);
    ASSERT_TRUE(write.has_value());
    ASSERT_NE(write->reply, nullptr); // NOLINT(bugprone-unchecked-optional-access)
    write->reply(0); // NOLINT(bugprone-unchecked-optional-access)
    EXPECT_EQ(replies, 1);
    EXPECT_TRUE(changes.TakeWrite(second).has_value());
}

TEST(JournalReplayTest, OnlyWhatIsMissingIsSent)
{
    std::vector<ChangeJournal::Record> records;
    for (std::uint64_t request = 1; request <= 4; ++request) {
        records.push_back(MakeRecord(request, MessageType::RequestWrite));
        records.back().context.places = { { .inode = 10, .parent = RootInode, .directory = false, .name = "file" } };
        records.back().context.file = File;
        records.back().context.fileInode = 10;
    }
    JournalReplay replay(MakeUnfinished(records));
    EXPECT_EQ(replay.GetClientId(), Client);
    Server server;
    EXPECT_FALSE(replay.Continue(2, 2, server.GetSend()));
    EXPECT_EQ(server.Types(), (std::vector { MessageType::RequestReclaimLeaves, MessageType::RequestReclaimFiles, MessageType::RequestWrite, MessageType::RequestWrite }));
    EXPECT_EQ(server.messages[2].id, 3U);
    EXPECT_TRUE(server.messages[2].repeated);
    EXPECT_EQ(server.messages[3].id, 4U);

    // Started anew before it did the last one.
    server.messages.clear();
    replay.NoteServerRestarted();
    EXPECT_FALSE(replay.Continue(3, 3, server.GetSend()));
    EXPECT_EQ(server.Types(), (std::vector { MessageType::RequestReclaimLeaves, MessageType::RequestReclaimFiles, MessageType::RequestWrite }));
    server.messages.clear();
    EXPECT_TRUE(replay.Continue(4, 4, server.GetSend()));
    EXPECT_TRUE(server.messages.empty());
}

// The file it makes is known to the server by then.
TEST(JournalReplayTest, NewFileIsNotReclaimed)
{
    auto create = MakeRecord(1, MessageType::RequestCreate);
    create.context.createdInode = 10;
    create.context.createdFile = File;
    auto write = MakeRecord(2, MessageType::RequestWrite);
    write.context.places = { { .inode = 10, .parent = RootInode, .directory = false, .name = "file" } };
    write.context.file = File;
    const auto unfinished = MakeUnfinished({ create, write });
    Server all;
    EXPECT_FALSE(JournalReplay(unfinished).Continue(0, 0, all.GetSend()));
    EXPECT_EQ(all.Types(), (std::vector { MessageType::RequestCreate, MessageType::RequestWrite }));
    // Made by the last run already: then it is.
    Server second;
    EXPECT_FALSE(JournalReplay(unfinished).Continue(1, 1, second.GetSend()));
    EXPECT_EQ(second.Types(), (std::vector { MessageType::RequestReclaimLeaves, MessageType::RequestReclaimFiles, MessageType::RequestWrite }));
}

// The client had not heard of the result: the write was recorded with the old
// name, which the file may have no more.
TEST(JournalReplayTest, RenameTheClientDidNotKnowOf)
{
    auto rename = MakeRecord(1, MessageType::RequestRename);
    rename.context.renamedParent = RootInode;
    rename.context.renamedName = "old";
    rename.context.renameWaits = true;
    auto write = MakeRecord(2, MessageType::RequestWrite);
    write.context.places = { { .inode = 10, .parent = RootInode, .directory = false, .name = "old" } };
    const std::vector reclaimed { MessageType::RequestReclaimLeaves, MessageType::RequestReclaimRename, MessageType::RequestWrite };
    Server server;
    EXPECT_FALSE(JournalReplay(MakeUnfinished({ rename, write })).Continue(1, 1, server.GetSend()));
    EXPECT_EQ(server.Types(), reclaimed);

    // Done on the client at once: the write has the new name.
    rename.context.renameWaits = false;
    write.context.places.front().name = "new";
    server.messages.clear();
    EXPECT_FALSE(JournalReplay(MakeUnfinished({ rename, write })).Continue(1, 1, server.GetSend()));
    EXPECT_EQ(server.Types(), (std::vector { MessageType::RequestReclaimLeaves, MessageType::RequestWrite }));
}

TEST(JournalReplayTest, ManyChangesAreSentInParts)
{
    std::vector<ChangeJournal::Record> records;
    for (std::uint64_t request = 1; request <= JournalReplay::MaxRecords + 1; ++request) {
        records.push_back(MakeRecord(request, MessageType::RequestWrite));
    }
    JournalReplay replay(MakeUnfinished(records));
    Server server;
    EXPECT_FALSE(replay.Continue(0, 0, server.GetSend()));
    EXPECT_EQ(server.messages.size(), JournalReplay::MaxRecords);
    server.messages.clear();
    EXPECT_FALSE(replay.Continue(JournalReplay::MaxRecords, JournalReplay::MaxRecords, server.GetSend()));
    EXPECT_EQ(server.messages.size(), 1U);
    EXPECT_TRUE(replay.Continue(JournalReplay::MaxRecords + 1, JournalReplay::MaxRecords + 1, server.GetSend()));
}

#endif
