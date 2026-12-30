// Tests for the message format and the matching engine. No broker needed.

#include "LobsterFeed.hpp"
#include "MatchingEngine.hpp"
#include "TradeSummary.hpp"

#include <cstdlib>
#include <iostream>
#include <limits>
#include <sstream>

// Unlike assert(), this also runs in Release builds.
#define CHECK(condition)                                                              \
    do {                                                                              \
        if (!(condition)) {                                                           \
            std::cerr << __FILE__ << ":" << __LINE__ << ": failed: " #condition "\n"; \
            std::exit(1);                                                             \
        }                                                                             \
    } while (false)

using wire::OrderType;

static wire::OrderMessage order(std::uint64_t sequence, OrderType type, bool buy, int id, int shares, int price)
{
    wire::OrderMessage m;
    m.type        = type;
    m.buy         = buy;
    m.sequence    = sequence;
    m.eventTimeNs = static_cast<std::int64_t>(sequence) * 1000;
    m.orderId     = id;
    m.shares      = shares;
    m.price       = price;
    return m;
}

static void testRoundTrip()
{
    auto in = order(std::numeric_limits<std::uint64_t>::max(), OrderType::Execute, true, -7, 300, 5859500);
    in.eventTimeNs = std::numeric_limits<std::int64_t>::min();
    auto out = wire::decodeOrder(wire::encode(in));
    CHECK(out);
    CHECK(out->type == in.type && out->buy == in.buy && out->sequence == in.sequence);
    CHECK(out->eventTimeNs == in.eventTimeNs && out->orderId == -7);
    CHECK(out->shares == 300 && out->price == 5859500);

    wire::TradeMessage t;
    t.sequence = 9;
    t.fill     = 2;
    t.buyId    = -7;
    t.price    = 101;
    auto trade = wire::decodeTrade(wire::encode(t));
    CHECK(trade && trade->sequence == 9 && trade->fill == 2 && trade->buyId == -7 && trade->price == 101);
}

static void testFormatIsLittleEndian()
{
    std::string bytes = wire::encode(order(1, OrderType::Add, true, 0x01020304, 0, 0));
    CHECK(bytes.size() == 31);
    CHECK(bytes[3] == 1 && bytes[10] == 0);
    CHECK(bytes[19] == 4 && bytes[20] == 3 && bytes[21] == 2 && bytes[22] == 1);
}

static void testRejectsBadBytes()
{
    std::string good = wire::encode(order(1, OrderType::Add, true, 1, 1, 1));
    CHECK(!wire::decodeOrder(""));
    CHECK(!wire::decodeOrder(good.substr(1)));
    CHECK(!wire::decodeOrder(good + "x"));
    for (std::size_t field : {0, 1, 2}) {                   // version, type, side
        std::string bad = good;
        bad[field] = 9;
        CHECK(!wire::decodeOrder(bad));
    }
}

static void testMatching()
{
    MatchingEngine engine;
    std::vector<wire::TradeMessage> trades;
    engine.apply("A", order(1, OrderType::Add, false, 1, 50, 101), trades);
    engine.apply("A", order(2, OrderType::Add, false, 2, 50, 102), trades);
    CHECK(trades.empty());

    engine.apply("A", order(3, OrderType::Add, true, 3, 70, 102), trades);
    CHECK(trades.size() == 2);
    CHECK(trades[0].price == 101 && trades[0].shares == 50 && trades[0].fill == 0);
    CHECK(trades[1].price == 102 && trades[1].shares == 20 && trades[1].fill == 1);
    CHECK(trades[1].buyId == 3 && trades[1].sellId == 2);
    CHECK(trades[1].sequence == 3 && trades[1].eventTimeNs == 3000);

    engine.apply("A", order(4, OrderType::Cancel, false, 2, 0, 0), trades);
    CHECK(trades.empty() && engine.orderCount() == 0);
}

static void testExecuteNeverRests()
{
    MatchingEngine engine;
    std::vector<wire::TradeMessage> trades;
    engine.apply("A", order(1, OrderType::Add, false, 1, 10, 100), trades);
    engine.apply("A", order(2, OrderType::Execute, true, -1, 30, 100), trades);
    CHECK(trades.size() == 1 && trades[0].shares == 10);
    CHECK(engine.orderCount() == 0);
}

static void testSymbolsAreSeparate()
{
    MatchingEngine engine;
    std::vector<wire::TradeMessage> trades;
    engine.apply("A", order(1, OrderType::Add, false, 1, 10, 100), trades);
    engine.apply("B", order(1, OrderType::Add, true, 1, 10, 100), trades);
    CHECK(trades.empty());
    CHECK(engine.book("A")->hasAsk() && !engine.book("A")->hasBid());
    CHECK(engine.book("B")->hasBid() && !engine.book("B")->hasAsk());
    CHECK(engine.book("C") == nullptr);
}

static void testResentMessagesAreIgnored()
{
    MatchingEngine engine;
    std::vector<wire::TradeMessage> trades;
    auto sell = order(1, OrderType::Add, false, 1, 10, 100);
    auto buy  = order(2, OrderType::Add, true, 2, 4, 100);
    engine.apply("A", sell, trades);
    engine.apply("A", buy, trades);
    CHECK(trades.size() == 1);
    engine.apply("A", sell, trades);
    CHECK(trades.empty());
    engine.apply("A", buy, trades);
    CHECK(trades.empty());
    CHECK(engine.book("A")->volumeAt(100, false) == 6);
}

static std::vector<FeedEvent> sampleFeed()
{
    // time, type, orderId, shares, price, direction
    std::vector<lobster::Message> a = {
        {1.0, 1, 1, 10, 100, -1}, {2.0, 1, 2, 10, 101, -1}, {3.0, 4, 1, 4, 100, -1},
        {3.5, 7, 0, 0, 0, -1},    {4.0, 4, 1, 6, 100, -1},  {5.0, 3, 2, 10, 101, -1},
    };
    std::vector<lobster::Message> b = {{1.5, 1, 1, 5, 200, 1}, {2.5, 4, 1, 5, 200, 1}};
    return mergeByTime({toFeed("A", a), toFeed("B", b)});
}

static void testLobsterMapping()
{
    auto feed = sampleFeed();
    CHECK(feed.size() == 7);                                // the halt is dropped
    CHECK(feed[0].symbol == "A" && feed[1].symbol == "B" && feed[2].symbol == "A");
    CHECK(feed[4].message.type == OrderType::Execute);
    CHECK(feed[4].message.buy && feed[4].message.orderId == -1);
    CHECK(feed[5].message.sequence == 4);                   // no gap where the halt was
}

// The property that recovery relies on: stopping anywhere, replaying the prefix silently
// and continuing gives exactly the trades of an uninterrupted run.
static void testRecoveryAtEveryPoint()
{
    auto feed = sampleFeed();
    std::vector<wire::TradeMessage> trades;

    TradeSummary expected;
    MatchingEngine uninterrupted;
    for (const auto& e : feed) {
        uninterrupted.apply(e.symbol, e.message, trades);
        for (const auto& t : trades) expected.add(e.symbol, t);
    }

    for (std::size_t crash = 0; crash <= feed.size(); ++crash) {
        TradeSummary actual;
        MatchingEngine before;
        for (std::size_t i = 0; i < crash; ++i) {
            before.apply(feed[i].symbol, feed[i].message, trades);
            for (const auto& t : trades) actual.add(feed[i].symbol, t);
        }
        MatchingEngine after;
        for (std::size_t i = 0; i < feed.size(); ++i) {
            after.apply(feed[i].symbol, feed[i].message, trades);
            if (i < crash) continue;
            for (const auto& t : trades) actual.add(feed[i].symbol, t);
        }
        std::ostringstream a;
        std::ostringstream b;
        a << actual;
        b << expected;
        CHECK(a.str() == b.str());
    }
}

int main()
{
    testRoundTrip();
    testFormatIsLittleEndian();
    testRejectsBadBytes();
    testMatching();
    testExecuteNeverRests();
    testSymbolsAreSeparate();
    testResentMessagesAreIgnored();
    testLobsterMapping();
    testRecoveryAtEveryPoint();
    std::cout << "all engine tests passed\n";
    return 0;
}
