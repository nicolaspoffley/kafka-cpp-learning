#include <iostream>
#include <string>
#include <vector>

#include <librdkafka/rdkafkacpp.h>

int main(int argc, char** argv) {
  const std::string bootstrap_servers = "localhost:9092";
  const std::string topic = (argc > 1) ? argv[1] : "demo-topic";

  std::string errstr;
  std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
  if (conf->set("bootstrap.servers", bootstrap_servers, errstr) != RdKafka::Conf::CONF_OK) {
    std::cerr << "Failed to set bootstrap.servers: " << errstr << std::endl;
    return 1;
  }

  std::unique_ptr<RdKafka::Producer> producer(RdKafka::Producer::create(conf.get(), errstr));
  if (!producer) {
    std::cerr << "Failed to create producer: " << errstr << std::endl;
    return 1;
  }

  std::vector<std::string> messages = {
      "hello kafka",
      "this is a test",
      "produced via librdkafka",
      "using C++ API",
      "bye"};

  std::cout << "Producing " << messages.size() << " messages to topic '" << topic << "'..." << std::endl;
  for (size_t i = 0; i < messages.size(); ++i) {
    const std::string key = "key-" + std::to_string(i);
    RdKafka::ErrorCode resp = producer->produce(
      topic, RdKafka::Topic::PARTITION_UA, RdKafka::Producer::RK_MSG_COPY,
      const_cast<char*>(messages[i].c_str()), messages[i].size(),
      key.data(), key.size(), /*timestamp=*/0, nullptr);

    if (resp != RdKafka::ERR_NO_ERROR) {
      std::cerr << "Produce failed: " << RdKafka::err2str(resp) << std::endl;
    }

    producer->poll(0);  // Serve delivery reports
  }

  RdKafka::ErrorCode flush_resp = producer->flush(5000 /* ms */);
  if (flush_resp != RdKafka::ERR_NO_ERROR) {
    std::cerr << "Failed to flush producer: " << RdKafka::err2str(flush_resp) << std::endl;
    return 1;
  }

  std::cout << "Done." << std::endl;
  return 0;
}
