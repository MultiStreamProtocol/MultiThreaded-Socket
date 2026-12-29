#include "ChangeJournal.hpp"
#include "TestPacketSize.hpp"
#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <ios>
#include <iterator>
#include <memory>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "FileCache/CacheFile.hpp"
#include "FileSystem/RequestWriteJob.hpp"
#include "FileTree.hpp"
#include "Inode.hpp"
#include "JournalReplay.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "RemoteFileHandle.hpp"
#include "SharedData.hpp"
#include "UnsyncedChanges.hpp"

namespace {

using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::FileSystem::RootInode;
using FastTransport::FileSystem::UnsyncedChanges;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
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
    void SetUp() override
    {
        TearDown();
        std::filesystem::create_directories(cacheFolder);
    }
    void TearDown() override
    {
        std::filesystem::remove_all(directory);
        std::filesystem::remove_all(cacheFolder);
    }

    [[nodiscard]] std::unique_ptr<ChangeJournal> Open() const
    {
        auto journal = std::make_unique<ChangeJournal>(directory, cacheFolder);
        journal->SetOwner(Client, Share);
        return journal;
    }
    [[nodiscard]] std::size_t Files() const
    {
        const auto files = std::filesystem::directory_iterator(directory);
        return static_cast<std::size_t>(std::ranges::count_if(files, [](const auto& entry) { return entry.path().filename() != "lock"; }));
    }

    [[nodiscard]] ChangeJournal::CacheFile MakeCacheFile(const std::string& name, std::streamoff offset, const std::vector<std::byte>& data) const
    {
        std::ofstream stream(cacheFolder / name, std::ios::binary);
        stream.seekp(offset);
        stream.write(reinterpret_cast<const char*>(data.data()), static_cast<std::streamsize>(data.size())); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
        return std::make_shared<const FastTransport::FileSystem::FileCache::CacheFile>(cacheFolder / name);
    }
    [[nodiscard]] bool JournalContains(const std::vector<std::byte>& data) const
    {
        const std::string_view text(reinterpret_cast<const char*>(data.data()), data.size()); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
        return std::ranges::any_of(std::filesystem::directory_iterator(directory), [&](const auto& entry) {
            std::ifstream stream(entry.path(), std::ios::binary);
            return std::string(std::istreambuf_iterator<char>(stream), {}).contains(text);
        });
    }

    std::filesystem::path cacheFolder = MakeDirectoryName() += "_cache"; // NOLINT(cppcoreguidelines-non-private-member-variables-in-classes,misc-non-private-member-variables-in-classes)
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

// Not written yet when it returns.
bool Add(ChangeJournal& journal, std::uint64_t request, std::size_t size, const JournalContext& context)
{
    // A write has both parts.
    const auto content = Content(request, size);
    const auto middle = content.begin() + static_cast<std::ptrdiff_t>(std::min<std::size_t>(size, 50));
    return journal.Add(request, context, std::make_shared<const std::vector<std::byte>>(content.begin(), middle), FastTransport::Test::MakeSharedData(std::span(middle, content.end())));
}

// What the server gets of the data; nothing if it refuses the message.
std::vector<std::byte> ReadBack(const ChangeJournal::FileData& data)
{
    // The end of the head is the size.
    std::vector<std::byte> head(16);
    std::ranges::copy(std::as_bytes(std::span(&data.size, 1)), head.begin() + 8);
    MessageWriter writer(FastTransport::Test::CreateBuffers((data.size / 1000) + 2));
    FastTransport::TaskQueue::RequestWriteJob::Repeat(writer, head, data);
    MessageReader reader(writer.GetWritedPackets());
    std::uint64_t ignored = 0;
    reader >> ignored;
    const auto parts = reader.ReadParts();
    return reader.IsBad() ? std::vector<std::byte>() : FastTransport::Test::ToVector(parts);
}

bool AddPlacedLater(ChangeJournal& journal, std::uint64_t request, const std::vector<std::byte>& data)
{
    return journal.Add(request, {}, std::make_shared<const std::vector<std::byte>>(Content(request, 50)), FastTransport::Test::MakeSharedData(data), ChangeJournal::DataPlace::ToldLater);
}

bool Write(ChangeJournal& journal, std::uint64_t request, std::size_t size, const JournalContext& context)
{
    const bool taken = Add(journal, request, size, context);
    journal.Drain();
    return taken && journal.IsReady();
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
            MessageWriter writer(FastTransport::Test::CreateBuffers((bytes / 1000) + 2));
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
    ChangeJournal::Record record { .context = {}, .request = request, .content = {}, .file = nullptr, .data = {} };
    MessageWriter writer(FastTransport::Test::CreateBuffers(2));
    writer << type << std::uint64_t { 0 };
    const auto content = std::make_shared<const std::vector<std::byte>>(writer.CopyWritten());
    record.content = *content;
    record.file = content;
    return record;
}

ChangeJournal::Unfinished MakeUnfinished(std::vector<ChangeJournal::Record> records)
{
    return { .client = Client, .share = Share, .records = std::move(records), .files = {}, .cacheFiles = {} };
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
    EXPECT_TRUE(std::ranges::equal(record.content, Content(2, 1'000'003)));
    ASSERT_EQ(record.context.places.size(), 2U);
    EXPECT_EQ(record.context.places[0].inode, 10U);
    EXPECT_EQ(record.context.places[0].parent, RootInode);
    EXPECT_EQ(record.context.places[0].kind, FastTransport::TaskQueue::FileKind::Directory);
    EXPECT_EQ(record.context.places[1].parent, 10U);
    EXPECT_EQ(record.context.places[1].name, "file");
    EXPECT_EQ(record.context.places[1].kind, FastTransport::TaskQueue::FileKind::Regular);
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
    EXPECT_TRUE(Write(*journal, 2, 100));
    journal->Abandon(false);
    journal.reset();
    // The state of the second record as it is while the record is being copied.
    // Records begin at 128 with a header of 48 bytes; the second of its numbers is
    // the size of the context.
    for (const auto& entry : std::filesystem::directory_iterator(directory)) {
        if (entry.path().filename() != "lock") {
            std::fstream file(entry.path(), std::ios::in | std::ios::out | std::ios::binary);
            std::array<char, 4> bytes {};
            file.seekg(132);
            file.read(bytes.data(), bytes.size());
            file.seekp(128 + ((48 + std::bit_cast<std::uint32_t>(bytes) + 100 + 7) / 8 * 8));
            file.write("\0\0\0\0", 4);
        }
    }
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
    journal->Drain();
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
    EXPECT_TRUE(std::ranges::equal(journal->GetUnfinished().front().records.front().content, Content(301, 50)));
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
        EXPECT_TRUE(std::ranges::equal(records[i].content, Content(i + 1, 300'000)));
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

// Its messages have another format: the server would misread them.
TEST_F(ChangeJournalTest, JournalOfAnEarlierVersionIsDeleted)
{
    auto journal = Open();
    EXPECT_TRUE(Write(*journal, 1, 100));
    journal->Abandon(false);
    journal.reset();
    ASSERT_EQ(Files(), 1U);
    for (const auto& entry : std::filesystem::directory_iterator(directory)) {
        if (entry.path().filename() != "lock") {
            std::fstream file(entry.path(), std::ios::in | std::ios::out | std::ios::binary);
            file.write("SNPJRNL1", 8);
        }
    }
    journal = Open();
    EXPECT_TRUE(journal->GetUnfinished().empty());
    EXPECT_EQ(Files(), 0U);
}

TEST_F(ChangeJournalTest, OneClientPerDirectory)
{
    const auto journal = Open();
    EXPECT_THROW(ChangeJournal { directory }, std::system_error);
}

TEST_F(ChangeJournalTest, NothingIsTakenBeforeTheServerIsKnown)
{
    ChangeJournal journal(directory);
    EXPECT_FALSE(journal.IsReady());
    EXPECT_FALSE(Add(journal, 1, 10, {}));
}

// Changes wait for the server then, until there is room again and the server has
// what could not be written.
TEST_F(ChangeJournalTest, DiskCannotBeWritten)
{
    auto journal = Open();
    std::filesystem::remove_all(directory);
    EXPECT_FALSE(Write(*journal, 1, 100));
    EXPECT_EQ(journal->GetData(1)->GetData().Size(), 50U) << "it may have to be sent again";

    // It looks again already, since Write asked IsReady.
    journal->Drain();
    std::filesystem::create_directories(directory);
    EXPECT_FALSE(journal->IsReady()) << "looks again in the background";
    journal->Drain();
    EXPECT_FALSE(Write(*journal, 2, 100)) << "it would be sent without the first one";
    EXPECT_NE(journal->GetData(2), nullptr);
    journal->Answered(1);
    EXPECT_FALSE(journal->IsReady());
    journal->Answered(2);
    EXPECT_TRUE(journal->IsReady());
    EXPECT_TRUE(Write(*journal, 3, 100));
    journal->Abandon(false);
    journal.reset();
    journal = Open();
    ASSERT_EQ(journal->GetUnfinished().size(), 1U);
    ASSERT_EQ(journal->GetUnfinished().front().records.size(), 1U);
    EXPECT_EQ(journal->GetUnfinished().front().records.front().request, 3U);
}

// The main queue goes on while the disk is slow.
TEST_F(ChangeJournalTest, AnsweredChangeIsNotWritten)
{
    auto journal = Open();
    journal->Drain();
    journal->Pause(true);
    ASSERT_TRUE(Add(*journal, 1, 100, {}));
    ASSERT_TRUE(Add(*journal, 2, 1'000'000, {}));
    ASSERT_TRUE(Add(*journal, 3, 100, {}));
    EXPECT_TRUE(journal->IsReady()) << "slow is not full";
    journal->Answered(2);
    const auto data = journal->GetData(1);
    ASSERT_NE(data, nullptr);
    EXPECT_EQ(data->GetData().Size(), 50U);

    journal->Pause(false);
    journal->Drain();
    EXPECT_EQ(journal->GetData(1), nullptr) << "only the journal has it now";
    EXPECT_TRUE(std::ranges::equal(journal->GetWritten(1).bytes, FastTransport::Test::ToVector(data->GetData())));

    journal->Abandon(false);
    journal.reset();
    journal = Open();
    ASSERT_EQ(journal->GetUnfinished().size(), 1U);
    const auto& records = journal->GetUnfinished().front().records;
    ASSERT_EQ(records.size(), 2U) << "what the server has was not written";
    EXPECT_EQ(records[0].request, 1U);
    EXPECT_EQ(records[1].request, 3U);
}

// The application was told of both. After a crash a file that was written and then
// renamed over another must not be there without its data.
TEST_F(ChangeJournalTest, NothingIsWrittenBeforeWhatWasMadeEarlier)
{
    auto journal = Open();
    const auto data = Content(1, 1000);
    ASSERT_TRUE(Add(*journal, 1, 100, {}));
    ASSERT_TRUE(AddPlacedLater(*journal, 2, data));
    ASSERT_TRUE(AddPlacedLater(*journal, 3, data));
    ASSERT_TRUE(Add(*journal, 4, 100, {}));
    journal->Place(3, MakeCacheFile("leaf-3", 0, data), 0);
    journal->Drain();
    EXPECT_EQ(journal->GetData(1), nullptr);
    EXPECT_NE(journal->GetData(3), nullptr);
    EXPECT_NE(journal->GetData(4), nullptr);
    EXPECT_TRUE(journal->HasUnwritten());

    // The server has it: the others need not wait any more.
    journal->Answered(2);
    journal->Drain();
    EXPECT_FALSE(journal->HasUnwritten());
    EXPECT_EQ(journal->GetData(4), nullptr);

    ASSERT_TRUE(AddPlacedLater(*journal, 5, data));
    ASSERT_TRUE(Add(*journal, 6, 100, {}));
    journal->Abandon(false);
    journal.reset();
    journal = Open();
    ASSERT_EQ(journal->GetUnfinished().size(), 1U);
    const auto& records = journal->GetUnfinished().front().records;
    ASSERT_EQ(records.size(), 3U);
    EXPECT_EQ(records[0].request, 1U);
    EXPECT_EQ(records[1].request, 3U);
    EXPECT_EQ(records[2].request, 4U);
}

// What waits when the client ends is written.
TEST_F(ChangeJournalTest, NothingIsLostAtTheEnd)
{
    auto journal = Open();
    journal->Pause(true);
    for (std::uint64_t request = 1; request <= 50; ++request) {
        ASSERT_TRUE(Add(*journal, request, 300'000, {}));
    }
    journal->Pause(false);
    journal.reset();
    journal = Open();
    ASSERT_EQ(journal->GetUnfinished().size(), 1U);
    EXPECT_EQ(journal->GetUnfinished().front().records.size(), 50U);
}

// The data of a write is in a cache file already: the journal has no copy, and keeps
// the file though the cache has no use for it any more.
TEST_F(ChangeJournalTest, DataStaysInTheCacheFile)
{
    auto journal = Open();
    const auto data = Content(1, 100'000);
    auto file = MakeCacheFile("leaf-5", 1000, data);
    const auto path = file->GetPath();
    ASSERT_TRUE(AddPlacedLater(*journal, 1, data));
    journal->Drain();
    EXPECT_NE(journal->GetData(1), nullptr) << "nobody has written it yet";
    journal->Place(1, std::move(file), 1000);
    journal->Drain();
    EXPECT_EQ(journal->GetData(1), nullptr) << "the packets are free";
    EXPECT_EQ(ReadBack(journal->GetWritten(1).file), data);
    EXPECT_FALSE(JournalContains(data)) << "a second copy";

    journal->Abandon(false);
    journal.reset();
    journal = Open();
    ASSERT_EQ(journal->GetUnfinished().size(), 1U);
    const auto& record = journal->GetUnfinished().front().records.front();
    EXPECT_TRUE(std::ranges::equal(record.content, Content(1, 50)));
    EXPECT_EQ(ReadBack(record.data), data);
    EXPECT_EQ(journal->GetCacheFiles(), (std::set<std::filesystem::path> { "leaf-5" }));
    journal->DropUnfinished(Client);
    EXPECT_FALSE(std::filesystem::exists(path));
}

TEST_F(ChangeJournalTest, AnsweredWriteNeedsNoCacheFile)
{
    auto journal = Open();
    const auto data = Content(1, 1000);
    auto file = MakeCacheFile("leaf-5", 0, data);
    const auto path = file->GetPath();
    for (const std::uint64_t request : { 1, 2 }) {
        ASSERT_TRUE(AddPlacedLater(*journal, request, data));
        journal->Place(request, file, 0);
    }
    file.reset();
    journal->Answered(1);
    journal->Drain();
    EXPECT_TRUE(std::filesystem::exists(path));
    journal->Answered(2);
    journal->Drain();
    EXPECT_FALSE(std::filesystem::exists(path));

    // The answer may come first.
    ASSERT_TRUE(AddPlacedLater(*journal, 3, data));
    journal->Answered(3);
    journal->Place(3, MakeCacheFile("leaf-6", 0, data), 0);
    journal->Drain();
    EXPECT_EQ(journal->Size(), 0U);
    EXPECT_FALSE(std::filesystem::exists(cacheFolder / "leaf-6"));
}

// The cache could not take it, or the client ends before it was asked.
TEST_F(ChangeJournalTest, DataThatIsInNoCacheFileIsCopied)
{
    auto journal = Open();
    const auto data = Content(1, 1000);
    ASSERT_TRUE(AddPlacedLater(*journal, 1, data));
    ASSERT_TRUE(AddPlacedLater(*journal, 2, data));
    journal->Place(1, nullptr, 0);
    journal->Drain();
    EXPECT_TRUE(std::ranges::equal(journal->GetWritten(1).bytes, data));
    journal.reset();
    journal = Open();
    ASSERT_EQ(journal->GetUnfinished().size(), 1U);
    const auto& records = journal->GetUnfinished().front().records;
    ASSERT_EQ(records.size(), 2U);
    EXPECT_EQ(records[0].content.size(), 1050U);
    EXPECT_EQ(records[1].content.size(), 1050U);
}

// An orderly end keeps the file for the next client. Other bytes than those
// written must not be sent.
TEST_F(ChangeJournalTest, WriteWithoutItsCacheFileIsNotSent)
{
    auto journal = Open();
    const auto data = Content(1, 1000);
    for (const std::uint64_t request : { 1, 2, 3 }) {
        ASSERT_TRUE(AddPlacedLater(*journal, request, data));
        journal->Place(request, MakeCacheFile("leaf-" + std::to_string(request), 0, data), 0);
    }
    journal.reset();
    std::filesystem::remove(cacheFolder / "leaf-1");
    std::filesystem::resize_file(cacheFolder / "leaf-2", 999);
    journal = Open();
    ASSERT_EQ(journal->GetUnfinished().size(), 1U);
    const auto& records = journal->GetUnfinished().front().records;
    ASSERT_EQ(records.size(), 1U);
    EXPECT_EQ(records[0].request, 3U);
    EXPECT_EQ(ReadBack(records[0].data), data);
}

// Neither other bytes nor fewer may reach the server, however few packets they take.
TEST_F(ChangeJournalTest, DataThatCannotBeReadIsRefusedByTheServer)
{
    for (const std::size_t size : { 10, 5000, 1'000'000 }) {
        const auto data = Content(1, size);
        const auto file = MakeCacheFile("leaf-5", 7, data);
        const ChangeJournal::FileData place { .file = file->GetPath(), .offset = 7, .size = size };
        EXPECT_EQ(ReadBack(place), data);
        std::filesystem::resize_file(place.file, size + 6);
        EXPECT_TRUE(ReadBack(place).empty()) << "too short: " << size;
        std::filesystem::remove(place.file);
        EXPECT_TRUE(ReadBack(place).empty()) << "gone: " << size;
    }
}

TEST_F(ChangeJournalTest, ChangesWaitForTheServerAfterATooLargeOne)
{
    auto journal = Open();
    EXPECT_FALSE(Write(*journal, 1, ChangeJournal::SegmentSize));
    journal->Answered(1);
    EXPECT_TRUE(Write(*journal, 2, 100));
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
        records.back().context.places = { { .inode = 10, .parent = RootInode, .kind = FastTransport::TaskQueue::FileKind::Regular, .name = "file" } };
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
    write.context.places = { { .inode = 10, .parent = RootInode, .kind = FastTransport::TaskQueue::FileKind::Regular, .name = "file" } };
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
    write.context.places = { { .inode = 10, .parent = RootInode, .kind = FastTransport::TaskQueue::FileKind::Regular, .name = "old" } };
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

// Its directory is gone, so nothing says where the file is. A place in the root
// would replace what has that name there.
TEST(JournalContextTest, FileOfAGoneDirectoryHasNoPlace)
{
    FileTree tree("/tmp/test_journal_gone", "/tmp/test_journal_gone/cache");
    const auto file = tree.GetRoot().AddChild("directory", std::filesystem::file_type::directory, 0).AddChild("file", std::filesystem::file_type::regular, 1).shared_from_this();
    tree.GetRoot().RemoveChild("directory");

    JournalContext context;
    context.Need(*file);

    EXPECT_TRUE(context.needed);
    EXPECT_TRUE(context.places.empty());
}

#endif
