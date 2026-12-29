#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <stop_token>
#include <utility>

#include "MultiList.hpp"
#include "SpinLock.hpp"

namespace FastTransport::Containers {

using namespace std::chrono_literals;

template <class T>
class LockedList {
public:
    LockedList();
    LockedList(const LockedList& that) = delete;
    LockedList(LockedList&& that) noexcept;
    LockedList& operator=(const LockedList& that) = delete;
    LockedList& operator=(LockedList&& that) noexcept; // NOLINT(fuchsia-overloaded-operator)
    ~LockedList();

    bool Wait(std::stop_token stop);
    template <class Predicate>
    bool Wait(std::stop_token stop, const Predicate& predicate);
    bool WaitEmpty(std::stop_token stop);
    bool WaitFor(std::stop_token stop);
    template <class Predicate>
    bool WaitFor(std::stop_token stop, const Predicate& predicate);
    void NotifyAll() noexcept;
    // Wakes at most `count` of those that wait. Enough only if each of them could take
    // what was added, and looks at the list again before it waits.
    void Notify(size_t count) noexcept;
    void LockedSplice(LockedList&& list) = delete;
    void LockedSplice(MultiList<T>&& list);
    // They are the next to be taken. For free packets: those used last are likely still
    // in the CPU's cache.
    void LockedSpliceFront(MultiList<T>&& list); // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    void LockedSwap(MultiList<T>& list);
    MultiList<T> LockedTryGenerate(size_t size);
    // Waits until there are `least` besides `leave` others, and takes up to
    // `most`. Nothing after `patience`.
    MultiList<T> WaitAndGenerate(std::stop_token stop, size_t least, size_t most, size_t leave, std::chrono::milliseconds patience);
    void LockedPushBack(T&& element);
    T LockedGetBack();
    [[nodiscard]] bool LockedEmpty() const;
    [[nodiscard]] size_t LockedSize() const;

private:
    MultiList<T> _list;

    using Mutex = FastTransport::Thread::SpinLock;

    mutable Mutex _mutex;
    std::condition_variable_any _condition;
};

template <class T>
LockedList<T>::LockedList() = default;

template <class T>
LockedList<T>::LockedList(LockedList&& that) noexcept
    : _list(std::move(that._list))
{
}

template <class T> // NOLINT(fuchsia-overloaded-operator)
LockedList<T>& LockedList<T>::operator=(LockedList&& that) noexcept
{
    _list = std::move(that._list);
    return *this;
}

template <class T>
LockedList<T>::~LockedList() = default;

template <class T>
bool LockedList<T>::Wait(std::stop_token stop)
{
    std::unique_lock<Mutex> lock(_mutex);
    return _condition.wait(lock, stop, [this] { return !_list.empty(); });
}

template <class T>
template <class Predicate>
bool LockedList<T>::Wait(std::stop_token stop, const Predicate& predicate)
{
    auto fullPredicate = [this, &predicate] { return !_list.empty() || predicate(); };
    std::unique_lock<Mutex> lock(_mutex);
    return _condition.wait(lock, stop, std::move(fullPredicate));
}

template <class T>
bool LockedList<T>::WaitEmpty(std::stop_token stop)
{
    std::unique_lock<Mutex> lock(_mutex);
    return _condition.wait(lock, stop, [this] { return _list.empty(); });
}

template <class T>
bool LockedList<T>::WaitFor(std::stop_token stop)
{
    std::unique_lock<Mutex> lock(_mutex);
    return _condition.wait_for(lock, stop, 50ms, [this] { return !_list.empty(); });
}

template <class T>
template <class Predicate>
bool LockedList<T>::WaitFor(std::stop_token stop, const Predicate& predicate)
{
    std::unique_lock<Mutex> lock(_mutex);
    return _condition.wait_for(lock, stop, 50ms, predicate);
}

template <class T>
void LockedList<T>::NotifyAll() noexcept
{
    _condition.notify_all();
}

template <class T>
void LockedList<T>::Notify(size_t count) noexcept
{
    for (; count > 0; count--) {
        _condition.notify_one();
    }
}

template <class T>
void LockedList<T>::LockedSplice(MultiList<T>&& list)
{
    if (list.empty()) {
        return;
    }

    const std::scoped_lock<Mutex> lock(_mutex);

    _list.splice(std::move(list));
}

template <class T>
void LockedList<T>::LockedSpliceFront(MultiList<T>&& list) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    if (list.empty()) {
        return;
    }

    const std::scoped_lock<Mutex> lock(_mutex);

    list.splice(std::move(_list));
    _list.swap(list);
}

template <class T>
void LockedList<T>::LockedSwap(MultiList<T>& list)
{
    const std::scoped_lock<Mutex> lock(_mutex);

    _list.swap(list);
}

template <class T>
MultiList<T> LockedList<T>::LockedTryGenerate(size_t size)
{
    MultiList<T> result;
    const std::scoped_lock<Mutex> lock(_mutex);

    if (size < _list.size()) {
        result = _list.TryGenerate(size);
    } else {
        _list.swap(result);
    }

    return result;
}

template <class T>
MultiList<T> LockedList<T>::WaitAndGenerate(std::stop_token stop, size_t least, size_t most, size_t leave, std::chrono::milliseconds patience)
{
    MultiList<T> result;
    std::unique_lock<Mutex> lock(_mutex);
    if (!_condition.wait_for(lock, stop, patience, [&] { return _list.size() >= least + leave; })) {
        return result;
    }
    if (const size_t count = std::min(most, _list.size() - leave); count < _list.size()) {
        result = _list.TryGenerate(count);
    } else {
        _list.swap(result);
    }
    return result;
}

template <class T>
void LockedList<T>::LockedPushBack(T&& element)
{
    const std::scoped_lock<Mutex> lock(_mutex);

    _list.push_back(std::move(element));
}

template <class T>
T LockedList<T>::LockedGetBack()
{
    const std::scoped_lock<Mutex> lock(_mutex);

    T result = std::move(_list.back());
    _list.pop_back();
    return result;
}

template <class T>
bool LockedList<T>::LockedEmpty() const
{
    const std::scoped_lock<Mutex> lock(_mutex);

    return _list.empty();
}

template <class T>
size_t LockedList<T>::LockedSize() const
{
    const std::scoped_lock<Mutex> lock(_mutex);

    return _list.size();
}
} // namespace FastTransport::Containers
