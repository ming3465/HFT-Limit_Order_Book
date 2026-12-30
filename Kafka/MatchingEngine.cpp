#include "MatchingEngine.hpp"

void MatchingEngine::apply(const std::string& symbol, const wire::OrderMessage& message,
                           std::vector<wire::TradeMessage>& out)
{
    out.clear();

    SymbolState& state = symbols[symbol];
    if (message.sequence <= state.lastSequence) return;
    state.lastSequence = message.sequence;

    fills.clear();
    switch (message.type) {
        case wire::OrderType::Add:
            state.book->addOrder(message.orderId, message.buy, message.shares, message.price, fills);
            break;
        case wire::OrderType::Cancel:
            state.book->cancelOrder(message.orderId);
            break;
        case wire::OrderType::Execute:
            fills = state.book->executeOrder(message.orderId, message.buy, message.shares, message.price);
            break;
    }

    std::uint32_t fill = 0;
    for (const Trade& trade : fills) {
        wire::TradeMessage t;
        t.sequence    = message.sequence;
        t.fill        = fill++;
        t.eventTimeNs = message.eventTimeNs;                // Trade::ts is a local clock, so it is not used
        t.buyId       = trade.buyId;
        t.sellId      = trade.sellId;
        t.shares      = trade.shares;
        t.price       = trade.price;
        out.push_back(t);
    }
}

const Book* MatchingEngine::book(const std::string& symbol) const
{
    auto it = symbols.find(symbol);
    return it == symbols.end() ? nullptr : it->second.book.get();
}

std::size_t MatchingEngine::orderCount() const
{
    std::size_t total = 0;
    for (const auto& [symbol, state] : symbols) {
        total += state.book->orderCount();
    }
    return total;
}
