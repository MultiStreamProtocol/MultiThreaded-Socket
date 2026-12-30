#include <gtest/gtest.h>

#include <cstddef>
#include <filesystem>
#include <string>
#include <vector>

#include "FileTree.hpp"
#include "Leaf.hpp"
#include "UnsentNames.hpp"

namespace FastTransport::Test {

using FileSystem::UnsentNames;

TEST(UnsentNamesTest, OnlyForThePartThatFollows)
{
    FileSystem::FileTree tree { "/tmp/test", "/tmp/test/cache" };
    const auto& root = tree.GetRoot();
    UnsentNames names;
    names.Keep(root, "b", { { .name = "c" } });
    EXPECT_FALSE(names.Take(root, "").has_value()) << "from the beginning: it is read again";
    EXPECT_TRUE(names.Take(root, "b").has_value());
    EXPECT_FALSE(names.Take(root, "b").has_value());
    names.Keep(root, "b", { { .name = "c" } });
    const auto rest = names.TakeRest(root);
    ASSERT_TRUE(rest.has_value());
    EXPECT_EQ(rest->after, "b");
    EXPECT_EQ(rest->names.size(), 1U);
    EXPECT_FALSE(names.TakeRest(root).has_value());
    names.Keep(root, "b", { { .name = "c" } });
    names.Forget(root);
    EXPECT_FALSE(names.Take(root, "b").has_value());
}

TEST(UnsentNamesTest, OfAFewDirectories)
{
    FileSystem::FileTree tree { "/tmp/test", "/tmp/test/cache" };
    std::vector<const FileSystem::Leaf*> directories;
    UnsentNames names;
    for (std::size_t index = 0; index <= UnsentNames::MaxDirectories; ++index) {
        directories.push_back(&tree.GetRoot().AddChild(std::to_string(index), std::filesystem::file_type::directory, 0));
        names.Keep(*directories.back(), "a", {});
    }
    EXPECT_FALSE(names.Take(*directories.front(), "a").has_value());
    EXPECT_TRUE(names.Take(*directories.at(1), "a").has_value());
}

} // namespace FastTransport::Test
