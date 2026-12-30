#ifndef KAFKA_UTIL_HPP
#define KAFKA_UTIL_HPP

#include <librdkafka/rdkafkacpp.h>

#include <atomic>
#include <csignal>
#include <cstdlib>
#include <initializer_list>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

namespace kafka {

inline constexpr const char* kOrdersTopic = "orders";
inline constexpr const char* kTradesTopic = "trades";

inline std::atomic<bool> stopRequested{false};

inline void stopOnSignal()
{
    auto handler = [](int) { stopRequested = true; };
    std::signal(SIGINT, handler);
    std::signal(SIGTERM, handler);
}

inline std::unique_ptr<RdKafka::Conf> makeConf(
    std::initializer_list<std::pair<const char*, std::string>> settings)
{
    std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
    std::string error;
    for (const auto& [name, value] : settings) {
        if (conf->set(name, value, error) != RdKafka::Conf::CONF_OK) {
            throw std::runtime_error(error);
        }
    }
    return conf;
}

inline void check(RdKafka::ErrorCode code, const std::string& what)
{
    if (code != RdKafka::ERR_NO_ERROR) {
        throw std::runtime_error(what + ": " + RdKafka::err2str(code));
    }
}

// Queues a message, waiting for space if the local queue is full.
inline void send(RdKafka::Producer& producer, const std::string& topic, const std::string& key,
                 std::string value)
{
    while (true) {
        RdKafka::ErrorCode code = producer.produce(
            topic, RdKafka::Topic::PARTITION_UA, RdKafka::Producer::RK_MSG_COPY,
            value.data(), value.size(), key.data(), key.size(), 0, nullptr, nullptr);
        if (code != RdKafka::ERR__QUEUE_FULL) {
            check(code, "produce to " + topic);
            break;
        }
        producer.poll(50);
    }
    producer.poll(0);
}

inline std::string defaultBrokers()
{
    const char* value = std::getenv("KAFKA_BROKERS");
    return value ? value : "localhost:9092";
}

} // namespace kafka

#endif
