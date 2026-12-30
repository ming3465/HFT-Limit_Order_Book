// Publishes LOBSTER message files to the orders topic.
//
// Usage:
//   lob_feed [--local] [--rate N] SYMBOL=message.csv [SYMBOL=message.csv ...]
//
//   --rate N   publish about N messages per second instead of as fast as possible
//   --local    skip Kafka, match in this process and print the expected trade summary
//
// The broker address comes from KAFKA_BROKERS (default localhost:9092).
// Sending the same file twice is safe: the engine ignores sequences it has applied.

#include "KafkaUtil.hpp"
#include "LobsterFeed.hpp"
#include "MatchingEngine.hpp"
#include "TradeSummary.hpp"

#include <chrono>
#include <iostream>
#include <thread>

namespace {

class DeliveryCounter : public RdKafka::DeliveryReportCb {
public:
    void dr_cb(RdKafka::Message& message) override
    {
        if (message.err() == RdKafka::ERR_NO_ERROR) ++delivered;
        else error = message.errstr();
    }

    std::size_t delivered = 0;
    std::string error;
};

void runLocal(const std::vector<FeedEvent>& events)
{
    MatchingEngine engine;
    TradeSummary summary;
    std::vector<wire::TradeMessage> trades;
    for (const auto& event : events) {
        engine.apply(event.symbol, event.message, trades);
        for (const auto& trade : trades) summary.add(event.symbol, trade);
    }
    std::cout << summary << "\n";
}

void publish(const std::vector<FeedEvent>& events, long rate)
{
    DeliveryCounter counter;
    auto conf = kafka::makeConf({
        {"bootstrap.servers", kafka::defaultBrokers()},
        {"enable.idempotence", "true"},                     // no loss, duplicates or reordering on retry
        {"partitioner", "murmur2_random"},                  // same symbol-to-partition mapping as Java clients
        {"linger.ms", "5"},
        {"compression.type", "lz4"},
    });
    std::string error;
    conf->set("dr_cb", &counter, error);
    std::unique_ptr<RdKafka::Producer> producer(RdKafka::Producer::create(conf.get(), error));
    if (!producer) throw std::runtime_error(error);

    auto start = std::chrono::steady_clock::now();
    std::size_t sent = 0;
    for (const auto& event : events) {
        if (kafka::stopRequested || !counter.error.empty()) break;
        kafka::send(*producer, kafka::kOrdersTopic, event.symbol, wire::encode(event.message));
        ++sent;
        if (rate > 0) {
            std::this_thread::sleep_until(start + std::chrono::duration<double>(double(sent) / double(rate)));
        }
    }
    producer->flush(30'000);

    std::chrono::duration<double> seconds = std::chrono::steady_clock::now() - start;
    std::cout << "published " << counter.delivered << " of " << events.size() << " orders in "
              << seconds.count() << " s (" << counter.delivered / seconds.count() / 1e3 << " k/s)\n";
    if (counter.delivered != sent) {
        throw std::runtime_error("some orders were not delivered: " + counter.error);
    }
}

} // namespace

int main(int argc, char** argv)
{
    try {
        bool local = false;
        long rate  = 0;
        std::vector<std::vector<FeedEvent>> feeds;
        for (int i = 1; i < argc; ++i) {
            std::string arg = argv[i];
            auto equals = arg.find('=');
            if (arg == "--local") {
                local = true;
            } else if (arg == "--rate" && i + 1 < argc) {
                rate = std::stol(argv[++i]);
            } else if (equals != std::string::npos && equals > 0) {
                std::string path = arg.substr(equals + 1);
                auto messages = lobster::loadMessages(path);
                if (messages.empty()) throw std::runtime_error("no messages in " + path);
                feeds.push_back(toFeed(arg.substr(0, equals), messages));
            } else {
                throw std::runtime_error("unknown argument: " + arg);
            }
        }
        if (feeds.empty()) {
            throw std::runtime_error("usage: lob_feed [--local] [--rate N] SYMBOL=message.csv ...");
        }

        auto events = mergeByTime(feeds);
        kafka::stopOnSignal();
        if (local) runLocal(events);
        else       publish(events, rate);
    } catch (const std::exception& e) {
        std::cerr << "lob_feed: " << e.what() << "\n";
        return 1;
    }
    return 0;
}
