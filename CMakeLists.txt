cmake_minimum_required(VERSION 3.16)
project(kafka_demo CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(PkgConfig REQUIRED)
pkg_check_modules(RDKAFKA REQUIRED IMPORTED_TARGET rdkafka++)

add_executable(producer producer.cpp)
target_link_libraries(producer PRIVATE PkgConfig::RDKAFKA)

add_executable(consumer consumer.cpp)
target_link_libraries(consumer PRIVATE PkgConfig::RDKAFKA)

# Ensure rpath contains brew/apt libs when running from build tree
set_target_properties(producer consumer PROPERTIES
  BUILD_RPATH "${RDKAFKA_LIBRARY_DIRS}"
  INSTALL_RPATH "${RDKAFKA_LIBRARY_DIRS}")
