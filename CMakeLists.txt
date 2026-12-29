cmake_minimum_required(VERSION 3.24)

project(market_data_ingestion LANGUAGES CXX)

# Use C++20, and stop if the compiler doesn't support it.
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Build the fast, optimized version unless told otherwise.
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release)
endif()

# Download IXWebSocket, the library that connects to BloFin.
include(FetchContent)
set(USE_TLS ON)  # Needed for secure wss:// connections.
FetchContent_Declare(
  ixwebsocket
  GIT_REPOSITORY https://github.com/machinezone/IXWebSocket.git
  GIT_TAG v11.4.5
  GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(ixwebsocket)

# Download simdjson, the library that reads JSON.
FetchContent_Declare(
  simdjson
  GIT_REPOSITORY https://github.com/simdjson/simdjson.git
  GIT_TAG v5.6.0
  GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(simdjson)

# Find the system's thread library, which std::jthread needs.
find_package(Threads REQUIRED)

# Find librdkafka, the library that talks to Kafka. Unlike the ones above, it's installed on the
# system (sudo apt install librdkafka-dev), so REQUIRED stops the build if it's missing.
find_path(RDKAFKA_INCLUDE_DIR librdkafka/rdkafkacpp.h REQUIRED)
find_library(RDKAFKA_LIBRARY rdkafka REQUIRED)        # The library itself, written in C.
find_library(RDKAFKA_CPP_LIBRARY rdkafka++ REQUIRED)  # Its C++ interface.

# Find Arrow and Parquet, which save our tables as Parquet files. They're installed on the
# system too, but from Apache's own repository, because Ubuntu doesn't have them.
# How to install them: https://arrow.apache.org/install
find_package(Arrow REQUIRED)
find_package(Parquet REQUIRED)

# Ask the compiler to warn about likely mistakes in our own code.
# (Used only on our targets, not on downloaded libraries like IXWebSocket.)
function(enable_warnings target)
  if(MSVC)
    target_compile_options(${target} PRIVATE /W4)
  else()
    target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic)
  endif()
endfunction()

# Shared code, built once and used by all the programs and tests.
add_library(market_data STATIC
  src/clean/cleaner.cpp
  src/clean/order_book.cpp
  src/clean/parse_number.cpp
  src/clean/parser.cpp
  src/clean/parser_pool.cpp
  src/collect/blofin_client.cpp
  src/collect/recording.cpp
  src/process/processor.cpp
  src/queue/kafka_consumer.cpp
  src/queue/kafka_producer.cpp
  src/queue/kafka_topics.cpp
  src/store/parquet_reader.cpp
  src/store/parquet_writer.cpp
  src/store/row_collector.cpp
)
# PUBLIC: programs that link market_data also get these include folders and libraries,
# because our headers (like blofin_client.hpp) include them.
target_include_directories(market_data PUBLIC src)
target_include_directories(market_data SYSTEM PUBLIC ${RDKAFKA_INCLUDE_DIR})
target_link_libraries(market_data PUBLIC ixwebsocket simdjson::simdjson Threads::Threads
  ${RDKAFKA_CPP_LIBRARY} ${RDKAFKA_LIBRARY} Parquet::parquet_shared Arrow::arrow_shared)
enable_warnings(market_data)

# Program 1: saves live BloFin data to a recording, and can also send it to Kafka.
add_executable(collector apps/collector.cpp)
target_link_libraries(collector PRIVATE market_data)
enable_warnings(collector)

# Program 2: prints a summary of a recording
add_executable(recording_info apps/recording_info.cpp)
target_link_libraries(recording_info PRIVATE market_data)
enable_warnings(recording_info)

# Program 3: measures how fast the parser is with different numbers of threads.
# It's built with everything else, so CI checks that it compiles, but only you run it.
add_executable(parser_bench bench/parser_bench.cpp)
target_link_libraries(parser_bench PRIVATE market_data)
enable_warnings(parser_bench)

# Program 4: cleans recordings and prints what was accepted, rejected and suspicious.
add_executable(clean_report apps/clean_report.cpp)
target_link_libraries(clean_report PRIVATE market_data)
enable_warnings(clean_report)

# Program 5: measures how fast the cleaner is, alone and together with the parser.
add_executable(cleaner_bench bench/cleaner_bench.cpp)
target_link_libraries(cleaner_bench PRIVATE market_data)
enable_warnings(cleaner_bench)

# Program 6: sends a recording through Kafka and checks that it comes back exactly the same.
add_executable(kafka_check apps/kafka_check.cpp)
target_link_libraries(kafka_check PRIVATE market_data)
enable_warnings(kafka_check)

# Program 7: converts recordings to Parquet files, without Kafka.
add_executable(recording_to_parquet apps/recording_to_parquet.cpp)
target_link_libraries(recording_to_parquet PRIVATE market_data)
enable_warnings(recording_to_parquet)

# Program 8: reads messages from Kafka, cleans them, and saves them as Parquet files.
add_executable(processor apps/processor.cpp)
target_link_libraries(processor PRIVATE market_data)
enable_warnings(processor)

# Program 9: checks that two folders with Parquet files hold exactly the same rows.
add_executable(compare_parquet apps/compare_parquet.cpp)
target_link_libraries(compare_parquet PRIVATE market_data)
enable_warnings(compare_parquet)

# Program 10: sends a recording to a Kafka topic, for tests and benchmarks.
add_executable(replayer apps/replayer.cpp)
target_link_libraries(replayer PRIVATE market_data)
enable_warnings(replayer)

# ---------- Tests ----------

# Download GoogleTest, the library we use to write tests.
set(INSTALL_GTEST OFF)
FetchContent_Declare(
  googletest
  GIT_REPOSITORY https://github.com/google/googletest.git
  GIT_TAG v1.15.2
  GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(googletest)

enable_testing()  # Lets the ctest command find our tests.

add_executable(recording_test tests/recording_test.cpp)
target_link_libraries(recording_test PRIVATE market_data GTest::gtest_main)
# Tells the test where to find the files in tests/data/.
target_compile_definitions(recording_test PRIVATE
  TEST_DATA_DIR="${CMAKE_CURRENT_SOURCE_DIR}/tests/data"
)
enable_warnings(recording_test)

add_executable(parse_number_test tests/parse_number_test.cpp)
target_link_libraries(parse_number_test PRIVATE market_data GTest::gtest_main)
enable_warnings(parse_number_test)

add_executable(parser_test tests/parser_test.cpp)
target_link_libraries(parser_test PRIVATE market_data GTest::gtest_main)
target_compile_definitions(parser_test PRIVATE
  TEST_DATA_DIR="${CMAKE_CURRENT_SOURCE_DIR}/tests/data"
)
enable_warnings(parser_test)

add_executable(parser_pool_test tests/parser_pool_test.cpp)
target_link_libraries(parser_pool_test PRIVATE market_data GTest::gtest_main)
target_compile_definitions(parser_pool_test PRIVATE
  TEST_DATA_DIR="${CMAKE_CURRENT_SOURCE_DIR}/tests/data"
)
enable_warnings(parser_pool_test)

add_executable(order_book_test tests/order_book_test.cpp)
target_link_libraries(order_book_test PRIVATE market_data GTest::gtest_main)
enable_warnings(order_book_test)

add_executable(cleaner_test tests/cleaner_test.cpp)
target_link_libraries(cleaner_test PRIVATE market_data GTest::gtest_main)
enable_warnings(cleaner_test)

add_executable(row_collector_test tests/row_collector_test.cpp)
target_link_libraries(row_collector_test PRIVATE market_data GTest::gtest_main)
enable_warnings(row_collector_test)

add_executable(parquet_writer_test tests/parquet_writer_test.cpp)
target_link_libraries(parquet_writer_test PRIVATE market_data GTest::gtest_main)
enable_warnings(parquet_writer_test)

add_executable(parquet_reader_test tests/parquet_reader_test.cpp)
target_link_libraries(parquet_reader_test PRIVATE market_data GTest::gtest_main)
enable_warnings(parquet_reader_test)

# These tests check what happens when Kafka is down, so they don't need it.
add_executable(kafka_producer_test tests/kafka_producer_test.cpp)
target_link_libraries(kafka_producer_test PRIVATE market_data GTest::gtest_main)
enable_warnings(kafka_producer_test)

# These tests need a running Kafka, and are skipped without it.
add_executable(kafka_test tests/kafka_test.cpp)
target_link_libraries(kafka_test PRIVATE market_data GTest::gtest_main)
enable_warnings(kafka_test)

# These need a running Kafka too.
add_executable(processor_test tests/processor_test.cpp)
target_link_libraries(processor_test PRIVATE market_data GTest::gtest_main)
enable_warnings(processor_test)

include(GoogleTest)
gtest_discover_tests(recording_test)
gtest_discover_tests(parse_number_test)
gtest_discover_tests(parser_test)
gtest_discover_tests(order_book_test)
gtest_discover_tests(cleaner_test)
gtest_discover_tests(row_collector_test)
gtest_discover_tests(parquet_writer_test PROPERTIES TIMEOUT 120)
gtest_discover_tests(parquet_reader_test)
gtest_discover_tests(kafka_producer_test PROPERTIES TIMEOUT 120)
gtest_discover_tests(kafka_test PROPERTIES TIMEOUT 120)
gtest_discover_tests(processor_test PROPERTIES TIMEOUT 120)
# If a pool hangs, stop the test after 2 minutes and report it as failed.
gtest_discover_tests(parser_pool_test PROPERTIES TIMEOUT 120)
