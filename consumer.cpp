#include <chrono>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include <librdkafka/rdkafkacpp.h>

int main(int argc, char** argv) {
  const std::string bootstrap_servers = "localhost:9092";
  const std::string topic = (argc > 1) ? argv[1] : "demo-topic";
  const std::string default_group_id = "demo-consumer-group-" +
      std::to_string(std::chrono::duration_cast<std::chrono::seconds>(
          std::chrono::system_clock::now().time_since_epoch()).count());
  const std::string group_id = (argc > 2) ? argv[2] : default_group_id;
  const int max_messages = 10;

  std::string errstr;
  std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
  if (conf->set("bootstrap.servers", bootstrap_servers, errstr) != RdKafka::Conf::CONF_OK) {
    std::cerr << "Failed to set bootstrap.servers: " << errstr << std::endl;
    return 1;
  }
  if (conf->set("group.id", group_id, errstr) != RdKafka::Conf::CONF_OK) {
    std::cerr << "Failed to set group.id: " << errstr << std::endl;
    return 1;
  }
  if (conf->set("auto.offset.reset", "earliest", errstr) != RdKafka::Conf::CONF_OK) {
    std::cerr << "Failed to set auto.offset.reset: " << errstr << std::endl;
    return 1;
  }
  if (conf->set("enable.partition.eof", "true", errstr) != RdKafka::Conf::CONF_OK) {
    std::cerr << "Failed to set enable.partition.eof: " << errstr << std::endl;
    return 1;
  }

  std::unique_ptr<RdKafka::KafkaConsumer> consumer(RdKafka::KafkaConsumer::create(conf.get(), errstr));
  if (!consumer) {
    std::cerr << "Failed to create consumer: " << errstr << std::endl;
    return 1;
  }

  std::vector<std::string> topics = {topic};
  RdKafka::ErrorCode resp = consumer->subscribe(topics);
  if (resp != RdKafka::ERR_NO_ERROR) {
    std::cerr << "Failed to subscribe to topic: " << RdKafka::err2str(resp) << std::endl;
    return 1;
  }

  std::cout << "Consuming up to " << max_messages << " messages from topic '" << topic
            << "' with group '" << group_id << "' (bootstrap " << bootstrap_servers << ")..." << std::endl;
  int messages_received = 0;
  int timeouts = 0;
  while (messages_received < max_messages) {
    std::unique_ptr<RdKafka::Message> msg(consumer->consume(1000));
    switch (msg->err()) {
      case RdKafka::ERR_NO_ERROR:
        std::cout << "Message " << messages_received + 1 << " received";
        if (msg->key()) {
          std::cout << " key: " << *msg->key();
        }
        std::cout << " payload: "
                  << std::string(static_cast<const char*>(msg->payload()), msg->len())
                  << std::endl;
        ++messages_received;
        timeouts = 0;
        break;
      case RdKafka::ERR__PARTITION_EOF:
        std::cout << "Reached end of partition, waiting for more..." << std::endl;
        break;
      case RdKafka::ERR__TIMED_OUT:
        ++timeouts;
        if (timeouts % 5 == 0) {
          std::cout << "Waiting for messages (" << timeouts << " timeouts)..." << std::endl;
        }
        break;
      default:
        std::cerr << "Consume error: " << msg->errstr() << std::endl;
        break;
    }
  }

  consumer->close();
  std::cout << "Done." << std::endl;
  return 0;
}
