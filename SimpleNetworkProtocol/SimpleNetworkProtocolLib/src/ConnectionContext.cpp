#include "ConnectionContext.hpp"

#include <atomic>
#include <cstddef>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <vector>

namespace FastTransport::Protocol {

ConnectionContext::ConnectionContext()
    : _intSettings(static_cast<size_t>(Settings::Max))
{
    _intSettings[static_cast<size_t>(Settings::MaxSpeed)] = std::numeric_limits<size_t>::max();
    _intSettings[static_cast<size_t>(Settings::MinSpeed)] = std::numeric_limits<size_t>::min();
    _intSettings[static_cast<size_t>(Settings::LogInterval)] = 0;
}
void ConnectionContext::SetInt(Settings key, size_t value)
{
    _intSettings[static_cast<size_t>(key)].store(value, std::memory_order_relaxed);
    NotifyIntSubscribers(key, value);
}
size_t ConnectionContext::GetInt(Settings key) const
{
    return _intSettings[static_cast<size_t>(key)];
}

ConnectionContext::Subscriber::Subscriber(const std::shared_ptr<ConnectionContext>& context)
    : _context(context)
{
}
ConnectionContext::Subscriber::Subscriber(const Subscriber&) = default;

ConnectionContext::Subscriber::Subscriber(Subscriber&&) noexcept = default;

ConnectionContext::Subscriber& ConnectionContext::Subscriber::operator=(const Subscriber&) = default;

ConnectionContext::Subscriber& ConnectionContext::Subscriber::operator=(Subscriber&&) noexcept = default;

ConnectionContext::Subscriber::~Subscriber()
{
    _context->UnSubscribe(*this);
}

void ConnectionContext::Subscribe(Subscriber& subscriber)
{
    const std::scoped_lock lock(_intSubscribersMutex);
    _intSubscribers.emplace_back(subscriber);

    for (auto& setting : _intSettings) {
        subscriber.OnSettingsChanged(static_cast<Settings>(&setting - _intSettings.data()), setting);
    }
}

void ConnectionContext::UnSubscribe(Subscriber& subscriber)
{
    const std::scoped_lock lock(_intSubscribersMutex);
    std::erase_if(_intSubscribers, [&subscriber](const std::reference_wrapper<Subscriber>& value) {
        return &value.get() == &subscriber;
    });
}

void ConnectionContext::NotifyIntSubscribers(Settings key, size_t value)
{
    const std::scoped_lock lock(_intSubscribersMutex);
    for (const auto& subscriber : _intSubscribers) {
        subscriber.get().OnSettingsChanged(key, value);
    }
}
} // namespace FastTransport::Protocol
