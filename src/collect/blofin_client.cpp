#include "collect/blofin_client.hpp"

#include <iostream>
#include <utility>

BlofinClient::BlofinClient(std::string url, std::string instrument, MessageHandler on_message)
    : url_(std::move(url)),
      instrument_(std::move(instrument)),
      on_message_(std::move(on_message)) {
    socket_.setUrl(url_);
    socket_.setPingInterval(20);  // seconds

    // BloFin rejects the library's default Origin header (403), so set our own.
    socket_.setExtraHeaders({{"Origin", "https://openapi.blofin.com"}});

    // The library calls this function whenever something happens.
    socket_.setOnMessageCallback([this](const ix::WebSocketMessagePtr& event) {
        switch (event->type) {
            case ix::WebSocketMessageType::Open:
                std::cerr << "Connected to BloFin\n";
                subscribe();
                break;
            case ix::WebSocketMessageType::Message:
                on_message_(event->str);
                break;
            case ix::WebSocketMessageType::Close:
                std::cerr << "Disconnected: " << event->closeInfo.reason << '\n';
                break;
            case ix::WebSocketMessageType::Error:
                std::cerr << "Connection error: " << event->errorInfo.reason << '\n';
                break;
            default:
                break;
        }
    });
}

BlofinClient::~BlofinClient() { stop(); }

void BlofinClient::start() { socket_.start(); }

void BlofinClient::stop() { socket_.stop(); }

void BlofinClient::subscribe() {
    std::string args;
    for (const char* channel : {"books", "trades", "tickers"}) {
        if (!args.empty()) args += ',';
        args += R"({"channel":")" + std::string(channel) + R"(","instId":")" + instrument_ + R"("})";
    }
    socket_.send(R"({"op":"subscribe","args":[)" + args + "]}");
}
