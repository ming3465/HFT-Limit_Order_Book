// Reads the trades topic from the beginning.
//
// Usage:
//   lob_trades             print trades, then keep following the topic
//   lob_trades --summary   print a summary of all committed trades and exit

#include "KafkaUtil.hpp"
#include "TradeSummary.hpp"

#include <iostream>
#include <vector>

namespace {

int partitionCount(RdKafka::KafkaConsumer& consumer)
{
    RdKafka::Metadata* raw = nullptr;
    kafka::check(consumer.metadata(true, nullptr, &raw, 10'000), "read topic metadata");
    std::unique_ptr<RdKafka::Metadata> metadata(raw);
    for (const auto* topic : *metadata->topics()) {
        if (topic->topic() == kafka::kTradesTopic) return static_cast<int>(topic->partitions()->size());
    }
    return 0;
}

} // namespace

int main(int argc, char** argv)
{
    try {
        bool summaryOnly = argc == 2 && std::string(argv[1]) == "--summary";
        if (argc > 1 && !summaryOnly) throw std::runtime_error("usage: lob_trades [--summary]");
        kafka::stopOnSignal();

        auto conf = kafka::makeConf({
            {"bootstrap.servers", kafka::defaultBrokers()},
            {"group.id", "lob-trades-reader"},              // required by the client, never committed to
            {"enable.auto.commit", "false"},
            {"enable.partition.eof", "true"},
            {"isolation.level", "read_committed"},          // hide trades from aborted transactions
        });
        std::string error;
        std::unique_ptr<RdKafka::KafkaConsumer> consumer(RdKafka::KafkaConsumer::create(conf.get(), error));
        if (!consumer) throw std::runtime_error(error);

        int partitions = partitionCount(*consumer);
        if (partitions == 0) throw std::runtime_error("the trades topic does not exist");

        std::vector<RdKafka::TopicPartition*> assignment;
        for (int p = 0; p < partitions; ++p) {
            assignment.push_back(RdKafka::TopicPartition::create(
                kafka::kTradesTopic, p, RdKafka::Topic::OFFSET_BEGINNING));
        }
        kafka::check(consumer->assign(assignment), "assign partitions");
        RdKafka::TopicPartition::destroy(assignment);

        TradeSummary summary;
        int finished = 0;
        while (!kafka::stopRequested && !(summaryOnly && finished == partitions)) {
            std::unique_ptr<RdKafka::Message> message(consumer->consume(200));
            if (message->err() == RdKafka::ERR__PARTITION_EOF) {
                ++finished;
                continue;
            }
            if (message->err() == RdKafka::ERR__TIMED_OUT) continue;
            kafka::check(message->err(), "read trades");

            std::string_view bytes(static_cast<const char*>(message->payload()), message->len());
            auto trade = wire::decodeTrade(bytes);
            if (!trade || !message->key()) throw std::runtime_error("unreadable trade message");
            if (summaryOnly) {
                summary.add(*message->key(), *trade);
            } else {
                std::cout << *message->key() << " " << trade->shares << "@" << trade->price
                          << " buy=" << trade->buyId << " sell=" << trade->sellId
                          << " seq=" << trade->sequence << "." << trade->fill << std::endl;
            }
        }
        if (summaryOnly) std::cout << summary << "\n";
        consumer->close();
    } catch (const std::exception& e) {
        std::cerr << "lob_trades: " << e.what() << "\n";
        return 1;
    }
    return 0;
}
