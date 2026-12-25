#include "NameChanges.hpp"

#ifdef __linux__

#include <filesystem>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include "FileHelpers.hpp"
#include "RemoteServers.hpp"

namespace FastTransport::Test {

bool ChangeNames(const std::filesystem::path& mount)
{
    const auto rename = [&](const char* from, const char* target) { return ::rename((mount / from).c_str(), (mount / target).c_str()) == 0; };
    return Check(mkdir((mount / "a").c_str(), 0755) == 0, "mkdir a")
        && Check(CreateWith(mount / "a" / "f", "first"), "create a/f")
        && Check(rename("a", "b"), "rename a b")
        && Check(mkdir((mount / "a").c_str(), 0700) == 0, "mkdir a again")
        && Check(CreateWith(mount / "b" / "g", "second"), "create b/g")
        && Check(rename("b/g", "a/g"), "rename b/g a/g")
        && Check(CreateWith(mount / "b" / "g", "third"), "create b/g again")
        && Check(rename("b/f", "b/g"), "rename b/f over b/g")
        && Check(CreateWith(mount / "b" / "t", "temporary"), "create b/t")
        && Check(unlink((mount / "b" / "t").c_str()) == 0, "unlink b/t")
        && Check(mkdir((mount / "b" / "sub").c_str(), 0755) == 0 && rmdir((mount / "b" / "sub").c_str()) == 0, "mkdir and rmdir b/sub")
        && Check(rename("b", "a/b"), "rename b a/b")
        && Check(rename("old", "a/old"), "rename old a/old")
        && Check(chmod((mount / "a" / "g").c_str(), 0600) == 0 && truncate((mount / "a" / "g").c_str(), 3) == 0, "chmod and truncate a/g");
}

bool NamesAreChanged(const std::filesystem::path& root)
{
    struct stat status {};
    constexpr mode_t PermissionBits = 07777;
    bool result = SameContent(ReadWhole(root / "a" / "b" / "g"), "first", "a/b/g") && SameContent(ReadWhole(root / "a" / "g"), "sec", "a/g") && SameContent(ReadWhole(root / "a" / "old"), "old", "a/old");
    result = Check(stat((root / "a").c_str(), &status) == 0 && (status.st_mode & PermissionBits) == 0700, "mode of a") && result; // NOLINT(bugprone-signed-bitwise)
    result = Check(stat((root / "a" / "g").c_str(), &status) == 0 && (status.st_mode & PermissionBits) == 0600, "mode of a/g") && result; // NOLINT(bugprone-signed-bitwise)
    for (const char* gone : { "b", "old", "a/f", "a/b/f", "a/b/t", "a/b/sub" }) {
        result = Check(!std::filesystem::exists(root / gone), gone) && result;
    }
    return result;
}

bool MadeAllChanges(const std::filesystem::path& root)
{
    std::error_code error;
    return std::filesystem::file_size(root / "a" / "g", error) == 3 && !error;
}

bool PrepareNames(const RestartSetup& setup)
{
    // Not on the server: its notification may be late.
    const bool result = Check(CreateWith(setup.mount / "old", "old") && SyncFile(setup.mount), "create old");
    // To the end: a part of a listing does not tell what is missing.
    const auto listed = std::distance(std::filesystem::directory_iterator(setup.mount), std::filesystem::directory_iterator {});
    return Check(listed == 1, "list the root") && result;
}

} // namespace FastTransport::Test

#endif // __linux__
