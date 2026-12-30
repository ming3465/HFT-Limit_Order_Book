#ifndef KAFKA_MATCHING_ENGINE_HPP
#define KAFKA_MATCHING_ENGINE_HPP

#include "Book.hpp"
#include "Messages.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

// One Book per symbol. Knows nothing about Kafka.
// The output depends only on the input, which is what makes replay a safe recovery.
class MatchingEngine {
public:
    // Replaces the contents of `out` with the trades caused by this message.
    // Messages whose sequence was already applied are ignored.
    void apply(const std::string& symbol, const wire::OrderMessage& message,
               std::vector<wire::TradeMessage>& out);

    const Book* book(const std::string& symbol) const;
    std::size_t orderCount() const;

private:
    struct SymbolState {
        std::unique_ptr<Book> book = std::make_unique<Book>();
        std::uint64_t         lastSequence = 0;
    };

    std::unordered_map<std::string, SymbolState> symbols;
    std::vector<Trade> fills;                               // reused to avoid an allocation per message
};

#endif
