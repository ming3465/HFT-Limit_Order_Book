#ifndef KAFKA_TRADE_SUMMARY_HPP
#define KAFKA_TRADE_SUMMARY_HPP

#include "Messages.hpp"

#include <cstdint>
#include <ostream>
#include <set>
#include <string>
#include <tuple>

// Fingerprint of a set of trades. Independent of the order in which partitions are read,
// so a Kafka run can be compared with an in-process run.
class TradeSummary {
public:
    void add(const std::string& symbol, const wire::TradeMessage& t)
    {
        ++trades;
        shares += t.shares;
        if (!seen.emplace(symbol, t.sequence, t.fill).second) ++duplicates;

        std::uint64_t hash = 14695981039346656037ull;       // FNV-1a
        for (unsigned char byte : symbol + '\0' + wire::encode(t)) {
            hash = (hash ^ byte) * 1099511628211ull;
        }
        checksum += hash;
    }

    friend std::ostream& operator<<(std::ostream& out, const TradeSummary& s)
    {
        return out << "trades=" << s.trades << " shares=" << s.shares
                   << " duplicates=" << s.duplicates << " checksum=" << std::hex << s.checksum << std::dec;
    }

private:
    std::uint64_t trades     = 0;
    std::int64_t  shares     = 0;
    std::uint64_t duplicates = 0;
    std::uint64_t checksum   = 0;
    std::set<std::tuple<std::string, std::uint64_t, std::uint32_t>> seen;
};

#endif
