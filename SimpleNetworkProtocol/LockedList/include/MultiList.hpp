#pragma once

#include <Tracy.hpp>
#include <cassert>
#include <cstddef>
#include <iterator>
#include <list>
#include <ranges>

namespace FastTransport::Containers {
template <class T>
class MultiList : std::ranges::view_interface<MultiList<T>> {
public:
    using value_type = T;
    class Iterator {
        friend MultiList;

    public:
        using value_type = T;
        using pointer = value_type*;
        using reference = value_type&;
        using iterator_category = std::bidirectional_iterator_tag;
        using difference_type = std::ptrdiff_t;

        Iterator() = default;
        Iterator(const Iterator& that) = default;
        Iterator(Iterator&&) = default;
        Iterator& operator=(const Iterator&) = default;
        Iterator& operator=(Iterator&& that) noexcept = default; // NOLINT(fuchsia-overloaded-operator) */
        ~Iterator() = default;
        explicit Iterator(MultiList<T>* container);
        Iterator(MultiList<T>* container, const std::list<std::list<T>>::iterator& it1);

        Iterator& operator++(); // NOLINT(fuchsia-overloaded-operator)
        const Iterator operator++(int); // NOLINT(fuchsia-overloaded-operator)
        Iterator& operator--(); // NOLINT(fuchsia-overloaded-operator)
        const Iterator operator--(int); // NOLINT(fuchsia-overloaded-operator)
        bool operator==(const Iterator& other) const; // NOLINT(fuchsia-overloaded-operator)
        bool operator!=(const Iterator& other) const; // NOLINT(fuchsia-overloaded-operator)
        T& operator*() const; // NOLINT(fuchsia-overloaded-operator)
        const T* operator->() const; // NOLINT(fuchsia-overloaded-operator)
        T* operator->(); // NOLINT(fuchsia-overloaded-operator)

    private:
        const MultiList<T>* _container = nullptr;

        std::list<std::list<T>>::iterator _it1 {};
        std::list<T>::iterator _it2 {};
    };

    class ConstIterator {
        friend MultiList;

    public:
        using value_type = T;
        using pointer = value_type*;
        using reference = value_type&;
        using iterator_category = std::bidirectional_iterator_tag;
        using difference_type = std::ptrdiff_t;

        ConstIterator() = default;
        explicit ConstIterator(const MultiList<T>* container);
        ConstIterator(const MultiList<T>* container, const std::list<std::list<T>>::const_iterator& it1);

        ConstIterator& operator++(); // NOLINT(fuchsia-overloaded-operator)
        const ConstIterator operator++(int); // NOLINT(fuchsia-overloaded-operator)
        ConstIterator& operator--(); // NOLINT(fuchsia-overloaded-operator)
        const ConstIterator operator--(int); // NOLINT(fuchsia-overloaded-operator)
        bool operator==(const ConstIterator& other) const; // NOLINT(fuchsia-overloaded-operator)
        bool operator!=(const ConstIterator& other) const; // NOLINT(fuchsia-overloaded-operator)
        const T& operator*() const; // NOLINT(fuchsia-overloaded-operator)
        const T* operator->() const; // NOLINT(fuchsia-overloaded-operator)
        const T* operator->(); // NOLINT(fuchsia-overloaded-operator)

    private:
        const MultiList<T>* _container = nullptr;

        std::list<std::list<T>>::const_iterator _it1 {};
        std::list<T>::const_iterator _it2 {};
    };

    MultiList() = default;
    virtual ~MultiList() = default;

    MultiList(const MultiList& that) = delete;
    MultiList(MultiList&& that) noexcept;
    MultiList& operator=(const MultiList& that) = delete;
    MultiList& operator=(MultiList&& that) noexcept;

    MultiList TryGenerate(std::size_t size);

    void push_back(T&& element);
    void splice(MultiList<T>&& that); // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    void splice(MultiList<T>& that, Iterator begin, Iterator end);
    [[nodiscard]] bool empty() const noexcept;
    [[nodiscard]] T& front();
    [[nodiscard]] T& back();
    void pop_back();
    [[nodiscard]] std::size_t size() const noexcept;

    [[nodiscard]] Iterator begin();
    [[nodiscard]] Iterator end();
    [[nodiscard]] ConstIterator begin() const;
    [[nodiscard]] ConstIterator end() const;
    [[nodiscard]] ConstIterator cbegin() const;
    [[nodiscard]] ConstIterator cend() const;
    Iterator erase(const Iterator& that);
    void swap(MultiList& that) noexcept;

private:
    std::list<std::list<T>> _lists {};
    size_t _size = 0;

    static constexpr int Size = 10;

    size_t SpliceInternalList(std::list<T>& list, std::list<T>::const_iterator begin, std::list<T>::const_iterator end);
};

template <class T>
MultiList<T>::Iterator::Iterator(MultiList<T>* container)
    : _container(container)
    , _it1(container->_lists.begin())
{
    if (_it1 != container->_lists.end()) {
        _it2 = _it1->begin();
    }
}

template <class T>
MultiList<T>::Iterator::Iterator(MultiList* container, const std::list<std::list<T>>::iterator& it1)
    : _container(container)
    , _it1(it1)
    , _it2()
{
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
MultiList<T>::Iterator& MultiList<T>::Iterator::operator++() // NOLINT(fuchsia-overloaded-operator)
{
    _it2++;
    if (_it2 == _it1->end()) {
        _it1++;
        if (_it1 == _container->_lists.end()) {
            const typename std::list<T>::iterator defaultIterator {};
            _it2 = defaultIterator;
        } else {
            _it2 = _it1->begin();
        }
    }

    return *this;
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
const MultiList<T>::Iterator MultiList<T>::Iterator::operator++(int) // NOLINT(fuchsia-overloaded-operator, readability-const-return-type)
{
    _it2++;
    if (_it2 == _it1->end()) {
        _it1++;
        if (_it1 == _container->_lists.end()) {
            const typename std::list<T>::iterator defaultIterator {};
            _it2 = defaultIterator;
        } else {
            _it2 = _it1->begin();
        }
    }

    return *this;
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
MultiList<T>::Iterator& MultiList<T>::Iterator::operator--() // NOLINT(fuchsia-overloaded-operator)
{
    if (_it1 == _container->_lists.end()) {
        _it1--;
        _it2 = _it1->end();
        _it2--;
        return *this;
    }

    if (_it2 == _it1->begin()) {
        _it1--;
        _it2 = _it1->end();
        _it2--;
        return *this;
    }

    _it2--;

    return *this;
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
const MultiList<T>::Iterator MultiList<T>::Iterator::operator--(int) // NOLINT(fuchsia-overloaded-operator, readability-const-return-type)
{
    auto copy = *this;
    operator--();
    return copy;
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
bool MultiList<T>::Iterator::operator==(const Iterator& other) const // NOLINT(fuchsia-overloaded-operator)
{
    if (_it1 == other._it1) {
        if (_it2 == other._it2) {
            return true;
        }

        if (_it1 == _container->_lists.end()) {
            return true;
        }
    }

    return false;
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
bool MultiList<T>::Iterator::operator!=(const Iterator& other) const // NOLINT(fuchsia-overloaded-operator)
{
    return !(*this == other);
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
T& MultiList<T>::Iterator::operator*() const // NOLINT(fuchsia-overloaded-operator)
{
    return *_it2;
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
const T* MultiList<T>::Iterator::operator->() const // NOLINT(fuchsia-overloaded-operator)
{
    return &(*_it2);
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
T* MultiList<T>::Iterator::operator->() // NOLINT(fuchsia-overloaded-operator)
{
    return &(*_it2);
}

template <class T>
MultiList<T>::ConstIterator::ConstIterator(const MultiList* container)
    : _container(container)
    , _it1(container->_lists.begin())
{
    if (_it1 != container->_lists.end()) {
        _it2 = _it1->begin();
    }
}

template <class T>
MultiList<T>::ConstIterator::ConstIterator(const MultiList* container, const std::list<std::list<T>>::const_iterator& it1)
    : _container(container)
    , _it1(it1)
    , _it2()
{
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
MultiList<T>::ConstIterator& MultiList<T>::ConstIterator::operator++() // NOLINT(fuchsia-overloaded-operator)
{
    _it2++;
    if (_it2 == _it1->end()) {
        _it1++;
        if (_it1 == _container->_lists.end()) {
            const typename std::list<T>::iterator defaultIterator {};
            _it2 = defaultIterator;
        } else {
            _it2 = _it1->begin();
        }
    }

    return *this;
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
const MultiList<T>::ConstIterator MultiList<T>::ConstIterator::operator++(int) // NOLINT(fuchsia-overloaded-operator, readability-const-return-type)
{
    auto copy = *this;
    operator++();
    return copy;
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
MultiList<T>::ConstIterator& MultiList<T>::ConstIterator::operator--() // NOLINT(fuchsia-overloaded-operator)
{
    if (_it1 == _container->_lists.end()) {
        _it1--;
        _it2 = _it1->end();
        _it2--;
        return *this;
    }

    if (_it2 == _it1->begin()) {
        _it1--;
        _it2 = _it1->end();
        _it2--;
        return *this;
    }

    _it2--;

    return *this;
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
const MultiList<T>::ConstIterator MultiList<T>::ConstIterator::operator--(int) // NOLINT(fuchsia-overloaded-operator, readability-const-return-type)
{
    auto copy = *this;
    operator--();
    return copy;
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
bool MultiList<T>::ConstIterator::operator==(const ConstIterator& other) const // NOLINT(fuchsia-overloaded-operator)
{
    return _it1 == other._it1 && _it2 == other._it2;
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
bool MultiList<T>::ConstIterator::operator!=(const ConstIterator& other) const // NOLINT(fuchsia-overloaded-operator)
{
    return !(*this == other);
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
const T& MultiList<T>::ConstIterator::operator*() const // NOLINT(fuchsia-overloaded-operator)
{
    return *_it2;
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
const T* MultiList<T>::ConstIterator::operator->() const // NOLINT(fuchsia-overloaded-operator)
{
    return &(*_it2);
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
const T* MultiList<T>::ConstIterator::operator->() // NOLINT(fuchsia-overloaded-operator)
{
    return &(*_it2);
}

template <class T>
MultiList<T>::MultiList(MultiList&& that) noexcept
    : _lists(std::move(that._lists))
    , _size(std::exchange(that._size, 0))
{
}

template <class T>
MultiList<T>& MultiList<T>::operator=(MultiList&& that) noexcept
{
    _lists = std::move(that._lists);
    _size = std::exchange(that._size, 0);
    return *this;
}

template <class T>
MultiList<T> MultiList<T>::TryGenerate(std::size_t size)
{
    ZoneScopedN("MultiList::TryGenerate");
    MultiList list;

    while (!_lists.empty() && size) {
        auto& front = _lists.front();
        const auto frontSize = front.size();
        if (frontSize > size) {
            const size_t taken = size;
            list._lists.emplace_back(0);

            auto iterator = front.begin();
            while (size-- != 0) {
                iterator++;
            }
            list._lists.back().splice(list._lists.back().end(), front, front.begin(), iterator);
            list._size += taken;
            _size -= taken;
            break;
        }

        list._size += frontSize;
        _size -= frontSize;
        list._lists.push_back(std::move(front));
        _lists.pop_front();

        size -= frontSize;
    }

    return list;
}

template <class T>
void MultiList<T>::push_back(T&& element)
{
    if (_lists.empty()) {
        _lists.emplace_back(0);
    }

    auto& list = _lists.back();
    if (list.size() < Size) {
        list.push_back(std::move(element));
    } else {
        _lists.emplace_back(0);
        _lists.back().push_back(std::move(element));
    }
    _size++;
}

template <class T>
void MultiList<T>::splice(MultiList<T>&& that) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    ZoneScopedN("MultiList::splice(&&)");
    if (!_lists.empty() && !that._lists.empty()) {
        auto& list = _lists.back();
        auto& thatList = that._lists.front();
        const auto newListSize = list.size() + thatList.size();
        if (newListSize < Size) {
            list.splice(list.end(), std::move(thatList));
            that._lists.pop_front();
        }
    }
    _lists.splice(_lists.end(), std::move(that._lists));
    _size += that._size;
    that._size = 0;
}

template <class T>
size_t MultiList<T>::SpliceInternalList(std::list<T>& list, std::list<T>::const_iterator begin, std::list<T>::const_iterator end)
{
    std::list<T> items;
    items.splice(items.end(), list, begin, end);
    assert(!items.empty());
    const size_t count = items.size();
    _lists.push_back(std::move(items));
    return count;
}

template <class T>
void MultiList<T>::splice(MultiList<T>& that, Iterator begin, Iterator end)
{
    ZoneScopedN("MultiList::splice(range)");
    size_t moved = 0;

    if (begin._it1 == end._it1) {
        if (begin._it2 == begin._it1->begin() && end._it2 == begin._it1->end()) {
            moved = begin._it1->size();
            _lists.splice(_lists.end(), that._lists, begin._it1);
        } else if (begin._it2 != end._it2) {
            moved = SpliceInternalList(*begin._it1, begin._it2, end._it2);
        }
        _size += moved;
        that._size -= moved;
        return;
    }

    {
        if (begin._it2 == begin._it1->begin()) {
            const auto it1 = begin._it1;
            moved += it1->size();
            begin._it1++;
            _lists.splice(_lists.end(), that._lists, it1);
        } else {
            moved += SpliceInternalList(*begin._it1, begin._it2, begin._it1->end());
            begin._it1++;
        }
    }

    if (begin._it1 == end._it1) {

        if (begin._it1 == that.end()._it1) {
            assert(!_lists.begin()->empty());
            _size += moved;
            that._size -= moved;
            return;
        }

        if (begin._it1->begin() == end._it2) {
            _size += moved;
            that._size -= moved;
            return;
        }

        moved += SpliceInternalList(*begin._it1, begin._it1->begin(), end._it2);
        _size += moved;
        that._size -= moved;
        return;
    }

    {
        if (end._it1 == that._lists.end()) {
            for (auto it = begin._it1; it != end._it1; ++it) {
                moved += it->size();
            }
            _lists.splice(_lists.end(), that._lists, begin._it1, end._it1);
            _size += moved;
            that._size -= moved;
            return;
        }

        const auto preEnd = end._it1;
        for (auto it = begin._it1; it != preEnd; ++it) {
            moved += it->size();
        }
        _lists.splice(_lists.end(), that._lists, begin._it1, preEnd);

        if (end._it2 != end._it1->begin()) {
            moved += SpliceInternalList(*end._it1, end._it1->begin(), end._it2);
        }
    }
    _size += moved;
    that._size -= moved;
}

template <class T>
[[nodiscard]] bool MultiList<T>::empty() const noexcept
{
    return _lists.empty();
}

template <class T>
T& MultiList<T>::front()
{
    return _lists.front().front();
}

template <class T>
T& MultiList<T>::back()
{
    return _lists.back().back();
}

template <class T>
void MultiList<T>::pop_back()
{
    _lists.back().pop_back();
    _size--;

    if (_lists.back().empty()) {
        _lists.pop_back();
    }
}

template <class T>
[[nodiscard]] std::size_t MultiList<T>::size() const noexcept
{
    return _size;
}

template <class T>
MultiList<T>::Iterator MultiList<T>::begin()
{
    return Iterator(this);
}

template <class T>
MultiList<T>::ConstIterator MultiList<T>::begin() const
{
    return ConstIterator(this);
}

template <class T>
MultiList<T>::ConstIterator MultiList<T>::cbegin() const
{
    return ConstIterator(this);
}

template <class T>
MultiList<T>::Iterator MultiList<T>::end()
{
    return Iterator(this, _lists.end());
}

template <class T>
MultiList<T>::ConstIterator MultiList<T>::end() const
{
    return ConstIterator(this, _lists.end());
}

template <class T>
MultiList<T>::ConstIterator MultiList<T>::cend() const
{
    return ConstIterator(this, _lists.end());
}

template <class T>
MultiList<T>::Iterator MultiList<T>::erase(const Iterator& that)
{
    _size--;
    Iterator newIterator = that;
    newIterator._it2 = newIterator._it1->erase(newIterator._it2);
    if (newIterator._it2 == newIterator._it1->end()) {
        if (newIterator._it1->empty()) {
            newIterator._it1 = _lists.erase(newIterator._it1);
        } else {
            newIterator._it1++;
        }

        if (newIterator._it1 != _lists.end()) {
            newIterator._it2 = newIterator._it1->begin();
        }
    }

    return newIterator;
}

template <class T>
void MultiList<T>::swap(MultiList& that) noexcept
{
    _lists.swap(that._lists);
    std::swap(_size, that._size);
}

} // namespace FastTransport::Containers
