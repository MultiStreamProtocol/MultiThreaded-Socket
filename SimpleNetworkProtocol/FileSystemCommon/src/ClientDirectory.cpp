#include "ClientDirectory.hpp"

#include <algorithm>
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
    _partsOnTheirWay = 1;
    _partsForListing = MinPartsForListing;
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
    if (_partsOnTheirWay > 0) {
        _partWanted = true;
        return std::nullopt;
    }
    _partsOnTheirWay = _knownUpTo ? 1 : 0;
    return _knownUpTo;
}

ClientDirectory::Parts ClientDirectory::TakePartsForListing()
{
    if (_leaf.IsDetached() || ChildrenKnown() || _partsOnTheirWay > 0 || !_knownUpTo) {
        return {};
    }
    _partsOnTheirWay = _partsForListing;
    _partsForListing = std::min(_partsForListing * 2, MaxPartsForListing);
    return { .after = *_knownUpTo, .count = _partsOnTheirWay };
}

std::optional<std::string> ClientDirectory::ListableUpTo() const
{
    return _leaf.IsDetached() || (_knownUpTo && !_allNames) ? std::nullopt : KnownUpTo();
}

void ClientDirectory::ListAgain()
{
    SetChildrenKnown(false);
    _knownUpTo.emplace();
    _allNames = true;
    _partsForListing = MinPartsForListing;
    _listingAsked = std::chrono::steady_clock::now();
}

bool ClientDirectory::NotePart(Part part, bool outdated)
{
    _partsOnTheirWay -= _partsOnTheirWay > 0 ? 1 : 0;
    const bool wanted = _partsOnTheirWay == 0 && std::exchange(_partWanted, false);
    if (ChildrenKnown() && (part.more || !part.after.empty())) {
        return false; // a listing was faster, or there were fewer parts than asked for
    }
    // A name may have gone from here since the parts before.
    if (outdated || (!part.after.empty() && _knownUpTo != part.after)) {
        _knownUpTo.reset();
        return false;
    }
    _allNames = part.all && (part.after.empty() || _allNames);
    if (part.more) {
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
    return _partsOnTheirWay > 0 && !_knownUpTo ? std::string() : _knownUpTo;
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
