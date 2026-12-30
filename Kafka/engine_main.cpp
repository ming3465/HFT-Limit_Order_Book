// Consumes orders, matches them, and publishes trades exactly once.
//
// Usage:
//   lob_engine [--instance NAME] [--exit-when-idle SECONDS]
//
// Run several engines with different instance names to split the partitions between them.
//
// Recovery: the books live only in memory. Trades and the input offset are committed in one
// Kafka transaction, so the committed offset marks exactly which orders already produced
// their trades. After a crash, orders below it are replayed silently to rebuild the books,
// and publishing resumes at the first order above it.

#include "KafkaUtil.hpp"
#include "MatchingEngine.hpp"

#include <chrono>
#include <iostream>
#include <map>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

constexpr int  kTimeoutMs      = 30'000;
constexpr int  kMaxBatch       = 10'000;
constexpr auto kMaxBatchAge    = std::chrono::milliseconds(20);

struct Partition {
    MatchingEngine    engine;
    std::int64_t      liveFrom   = 0;                       // first offset whose trades are not published yet
    std::int64_t      nextOffset = 0;
    Clock::time_point assignedAt = Clock::now();
};

class EngineApp : public RdKafka::RebalanceCb {
public:
    explicit EngineApp(const std::string& instance)
    {
        std::string error;
        auto producerConf = kafka::makeConf({
            {"bootstrap.servers", kafka::defaultBrokers()},
            {"transactional.id", "lob-engine-" + instance},
            {"partitioner", "murmur2_random"},
            {"linger.ms", "1"},
            {"compression.type", "lz4"},
        });
        producer.reset(RdKafka::Producer::create(producerConf.get(), error));
        if (!producer) throw std::runtime_error(error);
        // Also aborts a transaction left open by a crashed engine with this name.
        checkTransaction(producer->init_transactions(kTimeoutMs), "init transactions");

        auto consumerConf = kafka::makeConf({
            {"bootstrap.servers", kafka::defaultBrokers()},
            {"group.id", "lob-engine"},
            {"group.instance.id", instance},                // a restarted engine gets its partitions back at once
            {"session.timeout.ms", "10000"},
            {"partition.assignment.strategy", "range"},
            {"enable.auto.commit", "false"},
            {"isolation.level", "read_committed"},
            {"auto.offset.reset", "earliest"},
            {"queued.min.messages", "1000000"},             // keep fetching ahead while replaying
        });
        consumerConf->set("rebalance_cb", static_cast<RdKafka::RebalanceCb*>(this), error);
        consumer.reset(RdKafka::KafkaConsumer::create(consumerConf.get(), error));
        if (!consumer) throw std::runtime_error(error);
        kafka::check(consumer->subscribe({kafka::kOrdersTopic}), "subscribe");
    }

    void run(int idleSeconds)
    {
        auto lastMessage = Clock::now();
        while (!kafka::stopRequested) {
            std::unique_ptr<RdKafka::Message> message(consumer->consume(10));
            throwIfFailed();

            if (message->err() == RdKafka::ERR_NO_ERROR) {
                handle(*message);
                lastMessage = Clock::now();
            } else if (message->err() != RdKafka::ERR__TIMED_OUT) {
                std::cerr << "consumer: " << message->errstr() << "\n";
                if (message->err() == RdKafka::ERR__FATAL) throw std::runtime_error("fatal consumer error");
            }

            if (inTransaction && (batchSize >= kMaxBatch || Clock::now() - batchStart >= kMaxBatchAge)) {
                commit();
            }
            bool isIdle = Clock::now() - lastMessage >= std::chrono::seconds(idleSeconds);
            if (idleSeconds > 0 && !partitions.empty() && isIdle) break;
        }
        if (inTransaction) commit();
        std::chrono::duration<double> active = lastCommit - firstOrder;
        std::cout << "stopped after " << ordersProcessed << " orders and " << tradesPublished << " trades in "
                  << active.count() << " s\n";
        consumer->close();
        throwIfFailed();
    }

    // Called from inside consume() and close(). Exceptions must not cross librdkafka's
    // C code, so failures are stored and rethrown by throwIfFailed().
    void rebalance_cb(RdKafka::KafkaConsumer* c, RdKafka::ErrorCode code,
                      std::vector<RdKafka::TopicPartition*>& changed) override
    {
        try {
            if (code == RdKafka::ERR__ASSIGN_PARTITIONS) {
                assign(*c, changed);
            } else {
                if (inTransaction) {
                    if (c->assignment_lost()) abort();
                    else                      commit();
                }
                partitions.clear();
                c->unassign();
            }
        } catch (const std::exception& e) {
            failure = e.what();
            c->unassign();
        }
    }

private:
    std::unique_ptr<RdKafka::Producer>      producer;
    std::unique_ptr<RdKafka::KafkaConsumer> consumer;
    std::map<std::int32_t, Partition>       partitions;
    std::vector<wire::TradeMessage>         trades;
    std::string                             failure;

    bool              inTransaction   = false;
    int               batchSize       = 0;
    Clock::time_point batchStart;
    std::uint64_t     ordersProcessed = 0;
    std::uint64_t     tradesPublished = 0;
    Clock::time_point firstOrder;
    Clock::time_point lastCommit;

    void throwIfFailed() const
    {
        if (!failure.empty()) throw std::runtime_error(failure);
    }

    static void checkTransaction(RdKafka::Error* raw, const std::string& what)
    {
        std::unique_ptr<RdKafka::Error> error(raw);
        if (error) throw std::runtime_error(what + ": " + error->str());
    }

    void assign(RdKafka::KafkaConsumer& c, std::vector<RdKafka::TopicPartition*>& assigned)
    {
        kafka::check(c.committed(assigned, kTimeoutMs), "read committed offsets");
        for (auto* tp : assigned) {
            kafka::check(tp->err(), "read committed offset");
            std::int64_t low  = 0;
            std::int64_t high = 0;
            kafka::check(c.query_watermark_offsets(tp->topic(), tp->partition(), &low, &high, kTimeoutMs),
                         "read partition offsets");
            if (low > 0) {
                throw std::runtime_error("orders partition " + std::to_string(tp->partition()) +
                                         " has lost its first messages, so the book cannot be rebuilt."
                                         " Set retention.ms=-1 on the topic");
            }
            Partition& state = partitions[tp->partition()];
            state.liveFrom = tp->offset() > 0 ? tp->offset() : 0;
            tp->set_offset(RdKafka::Topic::OFFSET_BEGINNING);
            std::cout << "partition " << tp->partition() << ": replaying " << state.liveFrom
                      << " orders to rebuild the books" << std::endl;
        }
        kafka::check(c.assign(assigned), "assign partitions");
    }

    void handle(const RdKafka::Message& message)
    {
        Partition& state = partitions.at(message.partition());
        bool isLive = message.offset() >= state.liveFrom;
        if (isLive && !inTransaction) begin();

        std::string_view bytes(static_cast<const char*>(message.payload()), message.len());
        auto order = wire::decodeOrder(bytes);
        if (order && message.key()) {
            state.engine.apply(*message.key(), *order, trades);
        } else {
            trades.clear();
            std::cerr << "skipping unreadable order at partition " << message.partition()
                      << " offset " << message.offset() << "\n";
        }
        state.nextOffset = message.offset() + 1;

        if (isLive) {
            for (const auto& trade : trades) {
                kafka::send(*producer, kafka::kTradesTopic, *message.key(), wire::encode(trade));
            }
            tradesPublished += trades.size();
            ++ordersProcessed;
            ++batchSize;
        } else if (state.nextOffset >= state.liveFrom) {
            std::chrono::duration<double> seconds = Clock::now() - state.assignedAt;
            std::cout << "partition " << message.partition() << ": rebuilt " << state.engine.orderCount()
                      << " resting orders in " << seconds.count() << " s" << std::endl;
        }
    }

    void begin()
    {
        checkTransaction(producer->begin_transaction(), "begin transaction");
        inTransaction = true;
        batchSize     = 0;
        batchStart    = Clock::now();
        if (ordersProcessed == 0) firstOrder = batchStart;
    }

    // Any failure here ends the process. The books are already ahead of the last commit,
    // so the only safe way on is a restart, which replays from Kafka.
    void commit()
    {
        std::vector<RdKafka::TopicPartition*> offsets;
        for (const auto& [id, state] : partitions) {
            if (state.nextOffset > state.liveFrom) {
                offsets.push_back(RdKafka::TopicPartition::create(kafka::kOrdersTopic, id, state.nextOffset));
            }
        }
        std::unique_ptr<RdKafka::ConsumerGroupMetadata> group(consumer->groupMetadata());
        std::unique_ptr<RdKafka::Error> error(
            producer->send_offsets_to_transaction(offsets, group.get(), kTimeoutMs));
        RdKafka::TopicPartition::destroy(offsets);
        if (!error) error.reset(producer->commit_transaction(kTimeoutMs));
        if (error) {
            std::string reason = error->str();
            abort();
            throw std::runtime_error("commit failed, restart to recover: " + reason);
        }
        inTransaction = false;
        lastCommit    = Clock::now();
    }

    void abort()
    {
        inTransaction = false;
        std::unique_ptr<RdKafka::Error> error(producer->abort_transaction(kTimeoutMs));
        if (error) std::cerr << "abort transaction: " << error->str() << "\n";
    }
};

} // namespace

int main(int argc, char** argv)
{
    try {
        std::string instance = "1";
        int idleSeconds = 0;
        for (int i = 1; i < argc; ++i) {
            std::string arg = argv[i];
            if (arg == "--instance" && i + 1 < argc) instance = argv[++i];
            else if (arg == "--exit-when-idle" && i + 1 < argc) idleSeconds = std::stoi(argv[++i]);
            else throw std::runtime_error("usage: lob_engine [--instance NAME] [--exit-when-idle SECONDS]");
        }
        kafka::stopOnSignal();
        EngineApp(instance).run(idleSeconds);
    } catch (const std::exception& e) {
        std::cerr << "lob_engine: " << e.what() << "\n";
        return 1;
    }
    return 0;
}
