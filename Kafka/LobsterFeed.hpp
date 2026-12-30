#ifndef KAFKA_LOBSTER_FEED_HPP
#define KAFKA_LOBSTER_FEED_HPP

#include "LobsterReader.hpp"
#include "Messages.hpp"

#include <string>
#include <vector>

struct FeedEvent {
    std::string        symbol;
    wire::OrderMessage message;
};

// Same mapping as lobster::replay. Hidden executions and halts produce no event.
std::vector<FeedEvent> toFeed(const std::string& symbol, const std::vector<lobster::Message>& messages);

// Interleaves several symbols by event time, keeping the order within each symbol.
std::vector<FeedEvent> mergeByTime(const std::vector<std::vector<FeedEvent>>& feeds);

#endif
