#pragma once

#include <cstddef>
#include <memory>
#include <new>
#include <type_traits>

namespace FastTransport::Containers {

// Freed list nodes of one size, kept by the thread that freed them for its next ones.
// The threads that handle packets make and free nodes all the time.
template <std::size_t Size, std::size_t Alignment>
class SpareNodes {
public:
    // How many a thread keeps; it frees the rest.
    static constexpr std::size_t MaxBytes = std::size_t { 2 } << 20U;
    static constexpr std::size_t MaxCount = MaxBytes / Size;

    // nullptr if there is none.
    static void* Take() noexcept
    {
        Node* const node = _first;
        if (node != nullptr) {
            _first = node->next;
            --_count;
        }
        return node;
    }

    // Returns whether it was taken over.
    static bool Keep(void* memory) noexcept
    {
        if (_count >= MaxCount || _ended) {
            return false;
        }
        static thread_local const Cleaner cleaner;
        _first = ::new (memory) Node { .next = _first }; // NOLINT(cppcoreguidelines-owning-memory)
        ++_count;
        return true;
    }

private:
    struct Node {
        Node* next;
    };
    static_assert(Size >= sizeof(Node) && Alignment >= alignof(Node));

    struct Cleaner {
        Cleaner() = default;
        Cleaner(const Cleaner&) = delete;
        Cleaner(Cleaner&&) = delete;
        Cleaner& operator=(const Cleaner&) = delete;
        Cleaner& operator=(Cleaner&&) = delete;
        ~Cleaner()
        {
            // Lists may be destroyed after this, those of static objects.
            _ended = true;
            while (void* const memory = Take()) {
                ::operator delete(memory, std::align_val_t { Alignment });
            }
        }
    };

    inline static thread_local constinit Node* _first = nullptr;
    inline static thread_local constinit std::size_t _count = 0;
    inline static thread_local constinit bool _ended = false;
};

// Not with ASan: it would not see the use of a freed node.
#ifdef __SANITIZE_ADDRESS__
inline constexpr bool KeepSpareNodes = false;
#elifdef __has_feature
inline constexpr bool KeepSpareNodes = !__has_feature(address_sanitizer);
#else
inline constexpr bool KeepSpareNodes = true;
#endif

// For the nodes of std::list.
template <class T>
class NodeAllocator {
public:
    using value_type = T;
    using is_always_equal = std::true_type;

    NodeAllocator() = default;
    template <class U>
    NodeAllocator(const NodeAllocator<U>& /*that*/) noexcept // NOLINT(google-explicit-constructor, hicpp-explicit-conversions, cppcoreguidelines-explicit-constructor, misc-explicit-constructor): as the standard asks
    {
    }

    [[nodiscard]] T* allocate(std::size_t count)
    {
        if constexpr (KeepSpareNodes) {
            if (count == 1) {
                if (void* const memory = Spare::Take(); memory != nullptr) {
                    return static_cast<T*>(memory);
                }
            }
        }
        return static_cast<T*>(::operator new(count * sizeof(T), std::align_val_t { alignof(T) }));
    }

    void deallocate(T* memory, std::size_t count) noexcept
    {
        if constexpr (KeepSpareNodes) {
            if (count == 1 && Spare::Keep(memory)) {
                return;
            }
        }
        ::operator delete(memory, std::align_val_t { alignof(T) });
    }

    friend bool operator==(const NodeAllocator& /*left*/, const NodeAllocator& /*right*/) noexcept { return true; } // NOLINT(fuchsia-overloaded-operator)

private:
    using Spare = SpareNodes<sizeof(T), alignof(T)>;
};

} // namespace FastTransport::Containers
