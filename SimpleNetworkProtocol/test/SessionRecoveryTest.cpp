#include "SessionRecovery.hpp"
#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <stop_token>
#include <string>
#include <utility>
#include <vector>

#include "FileTree.hpp"
#include "IMessageSender.hpp"
#include "IPacket.hpp"
#include "Leaf.hpp"
#include "LocalChange.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "ReclaimedLeaves.hpp"
#include "RequestLog.hpp"
#include "UDPQueue.hpp"

namespace {

using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::Leaf;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Protocol::UDPQueue;
using FastTransport::TaskQueue::CollectReclaimedLeaves;
using FastTransport::TaskQueue::IMessageSender;
using FastTransport::TaskQueue::LocalChange;
using FastTransport::TaskQueue::RequestLog;
using FastTransport::TaskQueue::SessionRecovery;
using std::filesystem::file_type;

using Requests = std::map<std::uint64_t, RequestLog::Request>;

RequestLog::Request MakeRequest(LocalChange&& change)
{
    return { .change = std::move(change), .size = 0, .head = nullptr, .data = nullptr };
}

class ReclaimedLeavesTest : public testing::Test {
protected:
    void TearDown() override
    {
        for (const auto& leaf : known) {
            leaf->ReleaseRef(leaf->GetNlookup());
        }
    }

    // An entry the server told of.
    std::shared_ptr<Leaf> Add(Leaf& parent, const std::string& name, file_type type)
    {
        Leaf& leaf = parent.AddChild(std::filesystem::path(name), type, 0);
        leaf.SetServerInode(++lastInode);
        leaf.AddServerLookup();
        known.push_back(leaf.shared_from_this());
        return known.back();
    }
    std::shared_ptr<Leaf> AddFile(Leaf& parent, const std::string& name) { return Add(parent, name, file_type::regular); }
    std::shared_ptr<Leaf> AddDirectory(Leaf& parent, const std::string& name) { return Add(parent, name, file_type::directory); }

    // Path -> lookups, as the server is told after request `done`.
    [[nodiscard]] std::map<std::string, std::uint64_t> Names(const Requests& requests, std::uint64_t done)
    {
        std::map<const Leaf*, std::string> paths { { &root, "" } };
        std::map<std::string, std::uint64_t> names;
        for (const auto& entry : CollectReclaimedLeaves(root, requests, done)) {
            EXPECT_TRUE(paths.contains(entry.directory)) << entry.name << " goes before its directory";
            const auto path = paths[entry.directory] + "/" + entry.name;
            paths.emplace(entry.leaf, path);
            names.emplace(path, entry.lookups);
        }
        return names;
    }

    // NOLINTBEGIN(cppcoreguidelines-non-private-member-variables-in-classes,misc-non-private-member-variables-in-classes)
    FileTree tree { "/tmp/test", "/tmp/test/cache" };
    Leaf& root = tree.GetRoot();
    std::vector<std::shared_ptr<Leaf>> known;
    std::uint64_t lastInode = 1000;
    // NOLINTEND(cppcoreguidelines-non-private-member-variables-in-classes,misc-non-private-member-variables-in-classes)
};

using SessionRecoveryTest = ReclaimedLeavesTest;
using Expected = std::map<std::string, std::uint64_t>;

} // namespace

TEST_F(ReclaimedLeavesTest, DirectoriesGoFirst)
{
    const auto outer = AddDirectory(root, "outer");
    const auto inner = AddDirectory(*outer, "inner");
    const auto file = AddFile(*inner, "file");
    file->AddServerLookup();
    root.AddChild("unknown", file_type::regular, 0); // the server never told of it

    EXPECT_EQ(Names({}, 0), (Expected { { "/outer", 1 }, { "/outer/inner", 1 }, { "/outer/inner/file", 2 } }));
}

// What the client did and the server has not done is taken back, the rest not.
TEST_F(ReclaimedLeavesTest, ChangesAreTakenBackUpToTheLastDone)
{
    const auto directory = AddDirectory(root, "directory");
    const auto created = AddFile(root, "created");
    const auto removed = AddFile(*directory, "removed");
    directory->RemoveChild("removed");
    const auto rootLeaf = root.shared_from_this();

    Requests requests;
    requests.emplace(5, MakeRequest({ .kind = LocalChange::Kind::Create, .leaf = created, .parent = rootLeaf, .name = "created" }));
    requests.emplace(6, MakeRequest({ .kind = LocalChange::Kind::Remove, .leaf = removed, .parent = directory, .name = "removed" }));

    EXPECT_EQ(Names(requests, 4), (Expected { { "/directory", 1 }, { "/directory/removed", 1 } }));
    EXPECT_EQ(Names(requests, 5), (Expected { { "/directory", 1 }, { "/directory/removed", 1 }, { "/created", 1 } }));
    EXPECT_EQ(Names(requests, 6), (Expected { { "/directory", 1 }, { "/created", 1 } }));
}

// a -> b over another file, then b -> directory/c.
TEST_F(ReclaimedLeavesTest, RenamesAreTakenBackInTurn)
{
    const auto directory = AddDirectory(root, "directory");
    const auto file = AddFile(root, "a");
    const auto replaced = AddFile(root, "b");
    root.RemoveChild("b");
    root.MoveChild("a", root, "b");
    root.MoveChild("b", *directory, "c");
    const auto rootLeaf = root.shared_from_this();

    Requests requests;
    requests.emplace(1, MakeRequest({ .kind = LocalChange::Kind::Rename, .leaf = file, .parent = rootLeaf, .name = "a", .newParent = rootLeaf, .newName = "b", .replaced = replaced }));
    requests.emplace(2, MakeRequest({ .kind = LocalChange::Kind::Rename, .leaf = file, .parent = rootLeaf, .name = "b", .newParent = directory, .newName = "c" }));

    EXPECT_EQ(Names(requests, 2), (Expected { { "/directory", 1 }, { "/directory/c", 1 } }));
    EXPECT_EQ(Names(requests, 1), (Expected { { "/directory", 1 }, { "/b", 1 } }));
    const auto first = CollectReclaimedLeaves(root, requests, 0);
    EXPECT_EQ(Names(requests, 0), (Expected { { "/directory", 1 }, { "/a", 1 }, { "/b", 1 } }));
    EXPECT_TRUE(std::ranges::any_of(first, [&](const auto& entry) { return entry.name == "b" && entry.leaf == replaced.get(); }));
}

// Each name is told, the lookups once. The one of a link on its way comes with
// that request.
TEST_F(ReclaimedLeavesTest, LookupsOfAFileWithTwoNamesAreCountedOnce)
{
    const auto file = AddFile(root, "file");
    root.AddLink("link", file);
    file->AddServerLookup();
    const auto total = [](const Expected& names) { return names.at("/file") + names.at("/link"); };

    Requests requests;
    requests.emplace(1, MakeRequest({ .kind = LocalChange::Kind::Link, .leaf = file, .parent = root.shared_from_this(), .name = "link" }));
    EXPECT_EQ(total(Names(requests, 0)), 1U);
    EXPECT_EQ(total(Names(requests, 1)), 2U);
}

namespace {

class Sender final : public IMessageSender {
public:
    struct Sent {
        std::uint64_t request;
        MessageType type;
        bool repeated;
    } __attribute__((aligned(16)));

    void SendMessage(const std::stop_token& /*stop*/, std::uint64_t messageId, std::size_t packets, const std::function<void(MessageWriter&)>& write) override
    {
        MessageWriter writer(UDPQueue::CreateBuffers(packets));
        writer.SetId(messageId);
        write(writer);
        SendPackets(writer.GetWritedPackets());
    }
    void SendPackets(IPacket::List&& packets) override
    {
        MessageReader reader(std::move(packets));
        Sent message { .request = reader.GetId(), .type = {}, .repeated = reader.IsRepeated() };
        reader >> message.type;
        messages.push_back(message);
    }
    [[nodiscard]] std::vector<MessageType> TakeTypes()
    {
        std::vector<MessageType> types;
        for (const auto& message : std::exchange(messages, {})) {
            types.push_back(message.type);
        }
        return types;
    }

    std::vector<Sent> messages; // NOLINT(misc-non-private-member-variables-in-classes)
};

void AddRequest(RequestLog& log, MessageType type)
{
    MessageWriter writer(UDPQueue::CreateBuffers(2));
    writer.SetId(log.NextId());
    writer << type << std::uint64_t { 0 };
    log.Add(writer, {}, {}, nullptr, false);
}

} // namespace

TEST_F(SessionRecoveryTest, FirstSessionOnlySaysHello)
{
    RequestLog log;
    Sender sender;
    SessionRecovery recovery(tree, log, nullptr, sender);
    recovery.Start({});
    EXPECT_FALSE(recovery.IsRecovering()) << "requests need not wait";
    EXPECT_EQ(sender.TakeTypes(), std::vector { MessageType::RequestHello });
    recovery.OnServerReady({}, 0, 0);
    EXPECT_TRUE(sender.messages.empty());
}

// The server learns the files first, then gets the requests it had not done.
TEST_F(SessionRecoveryTest, RestartedServerGetsFilesThenRequests)
{
    (void)AddFile(root, "file");
    RequestLog log;
    AddRequest(log, MessageType::RequestSetTimes); // done
    AddRequest(log, MessageType::RequestRename); // begun
    AddRequest(log, MessageType::RequestFsync);
    Sender sender;
    SessionRecovery recovery(tree, log, nullptr, sender);

    recovery.OnServerRestarted({});
    EXPECT_TRUE(recovery.IsRecovering());
    EXPECT_EQ(sender.TakeTypes(), std::vector { MessageType::RequestHello });

    recovery.OnServerReady({}, 1, 2);
    EXPECT_FALSE(recovery.IsRecovering());
    ASSERT_EQ(sender.messages.size(), 4U);
    EXPECT_EQ(sender.messages.at(2).request, 2U);
    EXPECT_TRUE(sender.messages.at(2).repeated);
    EXPECT_EQ(sender.messages.at(3).request, 3U);
    EXPECT_EQ(sender.TakeTypes(), (std::vector { MessageType::RequestReclaimLeaves, MessageType::RequestReclaimRename, MessageType::RequestRename, MessageType::RequestFsync }));
}

#endif
