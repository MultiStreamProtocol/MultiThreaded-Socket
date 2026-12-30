#include "ClientDirectory.hpp"

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <sys/types.h>
#include <utility>

#include "ClientMetadata.hpp"
#include "Leaf.hpp"

namespace FastTransport::FileSystem {

ClientDirectory::ClientDirectory(const Leaf& leaf)
    : _leaf(leaf)
{
}

ClientDirectory::~ClientDirectory() = default;

void ClientDirectory::SetChildrenKnown(bool known) noexcept
{
    _childrenKnown = known;
    if (!known) {
        // Nor by the end of a listing that has begun: its pages may have had the
        // name that is gone from here.
        _listedUpTo = -1;
    }
    _knownUpTo.reset();
    _childrenKnownSince = std::chrono::steady_clock::now();
}

bool ClientDirectory::ChildrenKnown() const noexcept
{
    return _childrenKnown && _leaf.IsFresh(_childrenKnownSince);
}

bool ClientDirectory::TakeListingTurn() noexcept
{
    if (_leaf.IsDetached() || ChildrenKnown() || _leaf.IsFresh(_listingAsked)) {
        return false;
    }
    _listingAsked = std::chrono::steady_clock::now();
    _knownUpTo.reset();
    _partOnItsWay = true;
    _partWanted = false;
    return true;
}

std::optional<std::string> ClientDirectory::TakeNextPart()
{
    if (TakeListingTurn()) {
        return std::string();
    }
    if (_leaf.IsDetached() || ChildrenKnown()) {
        return std::nullopt;
    }
    if (_partOnItsWay) {
        _partWanted = true;
        return std::nullopt;
    }
    _partOnItsWay = _knownUpTo.has_value();
    return _knownUpTo;
}

bool ClientDirectory::NotePart(Part part, bool outdated)
{
    _partOnItsWay = false;
    const bool wanted = std::exchange(_partWanted, false);
    // A name may have gone from here since the parts before.
    if (outdated || (!part.after.empty() && _knownUpTo != part.after)) {
        _knownUpTo.reset();
        return false;
    }
    _allNames = part.all && (part.after.empty() || _allNames);
    if (part.more) {
        if (ChildrenKnown()) {
            return false; // a listing was faster
        }
        _knownUpTo = std::move(part.next);
        return wanted;
    }
    _knownUpTo.reset();
    if (_allNames) {
        SetChildrenKnown(true);
    }
    return false;
}

std::optional<std::string> ClientDirectory::KnownUpTo() const
{
    if (ChildrenKnown()) {
        return std::nullopt;
    }
    return _partOnItsWay && !_knownUpTo ? std::string() : _knownUpTo;
}

bool ClientDirectory::TakeRefreshTurn() noexcept
{
    const auto now = std::chrono::steady_clock::now();
    if (_leaf.IsDetached() || now - _listingAsked < ClientMetadata::ListedLifetime) {
        return false;
    }
    _listingAsked = now;
    return true;
}

void ClientDirectory::NoteMissing(const std::string& name)
{
    if (_missing.size() >= MaxMissing) {
        _missing.clear();
    }
    _missing.insert_or_assign(name, std::chrono::steady_clock::now());
}

bool ClientDirectory::IsKnownMissing(const std::string& name) const
{
    if (_leaf.GetChildren().contains(name)) {
        return false;
    }
    const auto missing = _missing.find(name);
    return ChildrenKnown() || (missing != _missing.end() && _leaf.IsFresh(missing->second));
}

void ClientDirectory::NoteListed(off_t offset, off_t next, std::uint64_t changes)
{
    if (offset == 0) {
        _listedSince = changes;
    } else if (offset != _listedUpTo) {
        _listedUpTo = -1;
        return;
    }
    // What changed meanwhile may be missing from the listing, or still be in it.
    if (_leaf.Client().ChangedSince(_listedSince)) {
        _listedUpTo = -1;
        return;
    }
    if (offset != 0 && next == offset) {
        SetChildrenKnown(true);
    }
    _listedUpTo = next;
}

} // namespace FastTransport::FileSystem
