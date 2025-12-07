# librdkafka C++ producer/consumer

A minimal producer and consumer example using librdkafka. Assumes Kafka is reachable at `localhost:9092` and librdkafka is installed via Homebrew (macOS).

## Start kafka 

```
docker-compose up
```

## Build

```sh
cmake -S . -B build
cmake --build build
```

## Run

```sh
./build/producer demo-topic
./build/consumer demo-topic            

```
