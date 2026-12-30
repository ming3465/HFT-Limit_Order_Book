#include "Messages.hpp"

#include <cstddef>
#include <type_traits>

namespace wire {
namespace {

constexpr std::uint8_t kVersion   = 1;
constexpr std::size_t  kOrderSize = 31;
constexpr std::size_t  kTradeSize = 37;

template <typename T>
void put(std::string& out, T value)
{
    auto bits = static_cast<std::make_unsigned_t<T>>(value);
    for (std::size_t i = 0; i < sizeof(T); ++i) {
        out.push_back(static_cast<char>((bits >> (8 * i)) & 0xFF));
    }
}

template <typename T>
T take(std::string_view& in)
{
    std::make_unsigned_t<T> bits = 0;
    for (std::size_t i = 0; i < sizeof(T); ++i) {
        auto byte = static_cast<std::make_unsigned_t<T>>(static_cast<unsigned char>(in[i]));
        bits = static_cast<std::make_unsigned_t<T>>(bits | (byte << (8 * i)));
    }
    in.remove_prefix(sizeof(T));
    return static_cast<T>(bits);
}

} // namespace

std::string encode(const OrderMessage& m)
{
    std::string out;
    out.reserve(kOrderSize);
    put(out, kVersion);
    put(out, static_cast<std::uint8_t>(m.type));
    put(out, static_cast<std::uint8_t>(m.buy ? 1 : 0));
    put(out, m.sequence);
    put(out, m.eventTimeNs);
    put(out, m.orderId);
    put(out, m.shares);
    put(out, m.price);
    return out;
}

std::string encode(const TradeMessage& m)
{
    std::string out;
    out.reserve(kTradeSize);
    put(out, kVersion);
    put(out, m.sequence);
    put(out, m.fill);
    put(out, m.eventTimeNs);
    put(out, m.buyId);
    put(out, m.sellId);
    put(out, m.shares);
    put(out, m.price);
    return out;
}

std::optional<OrderMessage> decodeOrder(std::string_view bytes)
{
    if (bytes.size() != kOrderSize || take<std::uint8_t>(bytes) != kVersion) return std::nullopt;

    auto type = take<std::uint8_t>(bytes);
    auto side = take<std::uint8_t>(bytes);
    if (type < 1 || type > 3 || side > 1) return std::nullopt;

    OrderMessage m;
    m.type        = static_cast<OrderType>(type);
    m.buy         = side == 1;
    m.sequence    = take<std::uint64_t>(bytes);
    m.eventTimeNs = take<std::int64_t>(bytes);
    m.orderId     = take<std::int32_t>(bytes);
    m.shares      = take<std::int32_t>(bytes);
    m.price       = take<std::int32_t>(bytes);
    return m;
}

std::optional<TradeMessage> decodeTrade(std::string_view bytes)
{
    if (bytes.size() != kTradeSize || take<std::uint8_t>(bytes) != kVersion) return std::nullopt;

    TradeMessage m;
    m.sequence    = take<std::uint64_t>(bytes);
    m.fill        = take<std::uint32_t>(bytes);
    m.eventTimeNs = take<std::int64_t>(bytes);
    m.buyId       = take<std::int32_t>(bytes);
    m.sellId      = take<std::int32_t>(bytes);
    m.shares      = take<std::int32_t>(bytes);
    m.price       = take<std::int32_t>(bytes);
    return m;
}

} // namespace wire
