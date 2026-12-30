#ifndef KAFKA_MESSAGES_HPP
#define KAFKA_MESSAGES_HPP

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

// Wire format shared by the feed, the engine and the trade reader.
// Fixed-size, little-endian on every platform. The symbol is the Kafka key.
namespace wire {

enum class OrderType : std::uint8_t {
    Add     = 1,                                            // match, then rest any remainder
    Cancel  = 2,
    Execute = 3,                                            // match, then drop any remainder
};

struct OrderMessage {
    OrderType     type        = OrderType::Add;
    bool          buy         = false;
    std::uint64_t sequence    = 0;                          // per symbol, starts at 1, strictly increasing
    std::int64_t  eventTimeNs = 0;                          // from the feed, never from the engine's clock
    std::int32_t  orderId     = 0;
    std::int32_t  shares      = 0;
    std::int32_t  price       = 0;
};

// (symbol, sequence, fill) identifies a trade. A replay produces the same values.
struct TradeMessage {
    std::uint64_t sequence    = 0;                          // of the order that caused the trade
    std::uint32_t fill        = 0;                          // 0, 1, 2... within that order
    std::int64_t  eventTimeNs = 0;
    std::int32_t  buyId       = 0;
    std::int32_t  sellId      = 0;
    std::int32_t  shares      = 0;
    std::int32_t  price       = 0;
};

std::string encode(const OrderMessage& m);
std::string encode(const TradeMessage& m);

// Empty if the size, version or a field is invalid.
std::optional<OrderMessage> decodeOrder(std::string_view bytes);
std::optional<TradeMessage> decodeTrade(std::string_view bytes);

} // namespace wire

#endif
