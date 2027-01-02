#pragma once

#include <Tracy.hpp>
#include <algorithm>
#include <array>
#include <cstddef>
#include <iterator>
#include <list>
#include <ranges>
#include <type_traits>
#include <utility>

#include "NodeAllocator.hpp"

namespace FastTransport::Containers {

// A list of chunks. The elements of a chunk lie side by side, so to walk over them is
// cheap even if another thread used them last. Whole chunks change lists without
// touching their elements; only at the ends of what is moved up to a chunk of them is
// moved one by one.
//
// An iterator stays valid until its element is moved by such a cut or by erase.
template <class T>
class MultiList : std::ranges::view_interface<MultiList<T>> {
public:
    static constexpr std::size_t ChunkSize = 32;

private:
    // Never empty while it is in a list.
    class Chunk {
    public:
        [[nodiscard]] T* begin() noexcept { return std::next(_elements.data(), static_cast<std::ptrdiff_t>(_first)); }
        [[nodiscard]] T* end() noexcept { return std::next(_elements.data(), static_cast<std::ptrdiff_t>(_last)); }
        [[nodiscard]] const T* begin() const noexcept { return std::next(_elements.data(), static_cast<std::ptrdiff_t>(_first)); }
        [[nodiscard]] const T* end() const noexcept { return std::next(_elements.data(), static_cast<std::ptrdiff_t>(_last)); }
        [[nodiscard]] std::size_t size() const noexcept { return _last - _first; }
        [[nodiscard]] bool empty() const noexcept { return _first == _last; }
        // At the end.
        [[nodiscard]] std::size_t GetSpace() const noexcept { return ChunkSize - _last; }

        void push_back(T&& element) { _elements.at(_last++) = std::move(element); }
        void pop_back() { _elements.at(--_last) = T {}; }
        // The elements before it move, those after it stay where they are.
        void Erase(T* element)
        {
            std::move_backward(begin(), element, std::next(element));
            _elements.at(_first++) = T {};
        }
        // The first `count` go to the end of `target`; the others stay where they are.
        void MoveFront(std::size_t count, Chunk& target)
        {
            std::move(begin(), std::next(begin(), static_cast<std::ptrdiff_t>(count)), target.end());
            target._last += count;
            _first += count;
        }
        // Those from `element` on go to the empty `target`; the others stay where they are.
        void MoveBack(T* element, Chunk& target)
        {
            const auto count = static_cast<std::size_t>(std::distance(element, end()));
            std::move(element, end(), target.begin());
            target._last = count;
            _last -= count;
        }

    private:
        std::array<T, ChunkSize> _elements {};
        std::size_t _first = 0;
        std::size_t _last = 0;
    };
    using Chunks = std::list<Chunk, NodeAllocator<Chunk>>;

    template <bool IsConst>
    class BasicIterator {
        friend MultiList;
        using ChunkIterator = std::conditional_t<IsConst, typename Chunks::const_iterator, typename Chunks::iterator>;

    public:
        using value_type = T;
        using pointer = std::conditional_t<IsConst, const T*, T*>;
        using reference = std::conditional_t<IsConst, const T&, T&>;
        using iterator_category = std::bidirectional_iterator_tag;
        using difference_type = std::ptrdiff_t;

        BasicIterator() = default;

        BasicIterator& operator++() // NOLINT(fuchsia-overloaded-operator)
        {
            _element = std::next(_element);
            if (_element == _chunk->end()) {
                *this = BasicIterator(*_chunks, std::next(_chunk));
            }
            return *this;
        }
        BasicIterator operator++(int) // NOLINT(fuchsia-overloaded-operator)
        {
            auto copy = *this;
            ++*this;
            return copy;
        }
        BasicIterator& operator--() // NOLINT(fuchsia-overloaded-operator)
        {
            if (_chunk == _chunks->end() || _element == _chunk->begin()) {
                --_chunk;
                _element = _chunk->end();
            }
            _element = std::prev(_element);
            return *this;
        }
        BasicIterator operator--(int) // NOLINT(fuchsia-overloaded-operator)
        {
            auto copy = *this;
            --*this;
            return copy;
        }
        bool operator==(const BasicIterator& that) const { return _chunk == that._chunk && _element == that._element; } // NOLINT(fuchsia-overloaded-operator)
        reference operator*() const { return *_element; } // NOLINT(fuchsia-overloaded-operator)
        pointer operator->() const { return _element; } // NOLINT(fuchsia-overloaded-operator)

    private:
        using ChunksPointer = std::conditional_t<IsConst, const Chunks*, Chunks*>;

        // The first element of the chunk, or the end of the list.
        BasicIterator(std::conditional_t<IsConst, const Chunks&, Chunks&> chunks, ChunkIterator chunk)
            : _chunks(&chunks)
            , _chunk(chunk)
            , _element(chunk == chunks.end() ? nullptr : chunk->begin())
        {
        }

        ChunksPointer _chunks = nullptr;
        ChunkIterator _chunk {};
        pointer _element = nullptr;
    };

public:
    using value_type = T;
    using Iterator = BasicIterator<false>;
    using ConstIterator = BasicIterator<true>;

    MultiList() = default;
    virtual ~MultiList() = default;

    MultiList(const MultiList& that) = delete;
    MultiList(MultiList&& that) noexcept
        : _chunks(std::move(that._chunks))
        , _size(std::exchange(that._size, 0))
    {
    }
    MultiList& operator=(const MultiList& that) = delete;
    MultiList& operator=(MultiList&& that) noexcept
    {
        _chunks = std::move(that._chunks);
        _size = std::exchange(that._size, 0);
        return *this;
    }

    // The first `size` elements, or all if there are fewer.
    MultiList TryGenerate(std::size_t size)
    {
        ZoneScopedN("MultiList::TryGenerate");
        MultiList list;
        if (size >= _size) {
            list.swap(*this);
            return list;
        }
        auto end = _chunks.begin();
        std::size_t rest = size;
        while (rest >= end->size()) {
            rest -= end->size();
            ++end;
        }
        if (rest != 0) {
            CutFront(end, rest);
        }
        list._chunks.splice(list._chunks.end(), _chunks, _chunks.begin(), end);
        list._size = size;
        _size -= size;
        return list;
    }

    // Whole chunks from the end, with at most `most` elements together.
    MultiList TakeBack(std::size_t most)
    {
        MultiList list;
        auto begin = _chunks.end();
        while (begin != _chunks.begin() && list._size + std::prev(begin)->size() <= most) {
            --begin;
            list._size += begin->size();
        }
        list._chunks.splice(list._chunks.end(), _chunks, begin, _chunks.end());
        _size -= list._size;
        return list;
    }

    void push_back(T&& element)
    {
        if (_chunks.empty() || _chunks.back().GetSpace() == 0) {
            _chunks.emplace_back();
        }
        _chunks.back().push_back(std::move(element));
        ++_size;
    }

    void splice(MultiList&& that) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    {
        ZoneScopedN("MultiList::splice(&&)");
        if (that._chunks.empty()) {
            return;
        }
        // So that many small lists do not make many chunks that are nearly empty.
        if (!_chunks.empty() && that._chunks.front().size() <= _chunks.back().GetSpace()) {
            auto& front = that._chunks.front();
            front.MoveFront(front.size(), _chunks.back());
            that._chunks.pop_front();
        }
        _chunks.splice(_chunks.end(), that._chunks);
        _size += std::exchange(that._size, 0);
    }

    // Returns the place of `end`: in `that`, the element after the ones taken. What is
    // before `begin` stays in place; `end` itself does if `that` is taken from its start.
    Iterator splice(MultiList& that, Iterator begin, Iterator end)
    {
        ZoneScopedN("MultiList::splice(range)");
        if (begin == end) {
            return end;
        }
        auto first = begin._chunk;
        if (begin._element != first->begin()) {
            first = that._chunks.emplace(std::next(first));
            if (end._chunk == begin._chunk) {
                end._chunk = first;
                end._element = std::next(first->begin(), std::distance(begin._element, end._element));
            }
            begin._chunk->MoveBack(begin._element, *first);
        }
        if (end._chunk != that._chunks.end() && end._element != end._chunk->begin()) {
            const auto cut = that.CutFront(end._chunk, end._element - end._chunk->begin());
            if (first == end._chunk) {
                first = cut;
            }
        }
        std::size_t moved = 0;
        for (auto chunk = first; chunk != end._chunk; ++chunk) {
            moved += chunk->size();
        }
        _chunks.splice(_chunks.end(), that._chunks, first, end._chunk);
        _size += moved;
        that._size -= moved;
        return end;
    }

    [[nodiscard]] bool empty() const noexcept { return _size == 0; }
    [[nodiscard]] T& front() { return *_chunks.front().begin(); }
    [[nodiscard]] T& back() { return *std::prev(_chunks.back().end()); }
    void pop_back()
    {
        _chunks.back().pop_back();
        if (_chunks.back().empty()) {
            _chunks.pop_back();
        }
        --_size;
    }
    [[nodiscard]] std::size_t size() const noexcept { return _size; }

    [[nodiscard]] Iterator begin() { return Iterator(_chunks, _chunks.begin()); }
    [[nodiscard]] Iterator end() { return Iterator(_chunks, _chunks.end()); }
    [[nodiscard]] ConstIterator begin() const { return ConstIterator(_chunks, _chunks.begin()); }
    [[nodiscard]] ConstIterator end() const { return ConstIterator(_chunks, _chunks.end()); }
    [[nodiscard]] ConstIterator cbegin() const { return begin(); }
    [[nodiscard]] ConstIterator cend() const { return end(); }

    // Returns the next one. It and all after it stay in place.
    Iterator erase(const Iterator& that)
    {
        const Iterator next = std::next(that);
        that._chunk->Erase(that._element);
        if (that._chunk->empty()) {
            _chunks.erase(that._chunk);
        }
        --_size;
        return next;
    }

    void swap(MultiList& that) noexcept
    {
        _chunks.swap(that._chunks);
        std::swap(_size, that._size);
    }

private:
    // The first `count` of the chunk, not all, go to a new one before it.
    Chunks::iterator CutFront(Chunks::iterator chunk, std::size_t count)
    {
        const auto cut = _chunks.emplace(chunk);
        chunk->MoveFront(count, *cut);
        return cut;
    }

    Chunks _chunks;
    std::size_t _size = 0;
};

} // namespace FastTransport::Containers
