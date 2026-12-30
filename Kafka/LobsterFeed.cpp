#include "LobsterFeed.hpp"

#include <algorithm>
#include <cmath>

std::vector<FeedEvent> toFeed(const std::string& symbol, const std::vector<lobster::Message>& messages)
{
    std::vector<FeedEvent> out;
    out.reserve(messages.size());
    std::uint64_t sequence = 0;

    for (const auto& m : messages) {
        wire::OrderMessage o;
        o.buy     = m.direction == 1;
        o.orderId = m.orderId;
        switch (m.type) {
            case 1:
                o.type = wire::OrderType::Add;
                break;
            case 2:
            case 3:
                o.type = wire::OrderType::Cancel;
                break;
            case 4:
                // LOBSTER reports the resting side, so the incoming order is the opposite side.
                o.type    = wire::OrderType::Execute;
                o.buy     = !o.buy;
                o.orderId = -m.orderId;
                break;
            default:
                continue;
        }
        o.sequence    = ++sequence;
        o.eventTimeNs = std::llround(m.time * 1e9);
        o.shares      = m.shares;
        o.price       = m.price;
        out.push_back(FeedEvent{symbol, o});
    }
    return out;
}

std::vector<FeedEvent> mergeByTime(const std::vector<std::vector<FeedEvent>>& feeds)
{
    std::vector<FeedEvent> out;
    for (const auto& feed : feeds) {
        out.insert(out.end(), feed.begin(), feed.end());
    }
    std::stable_sort(out.begin(), out.end(), [](const FeedEvent& a, const FeedEvent& b) {
        return a.message.eventTimeNs < b.message.eventTimeNs;
    });
    return out;
}
