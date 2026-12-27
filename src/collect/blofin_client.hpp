#pragma once

#include <functional>
#include <string>

#include <ixwebsocket/IXWebSocket.h>

// Connects to BloFin and hands over every raw message it receives.
class BlofinClient {
public:
    // A function that gets called with each raw JSON message.
    using MessageHandler = std::function<void(const std::string& message)>;

    BlofinClient(std::string url, std::string instrument, MessageHandler on_message);
    ~BlofinClient();

    // One client owns one connection, so it can't be copied.
    BlofinClient(const BlofinClient&) = delete;
    BlofinClient& operator=(const BlofinClient&) = delete;

    void start();  // Connects in the background and returns right away.
    void stop();   // Closes the connection.

private:
    void subscribe();  // Tells BloFin which data we want.

    std::string url_;
    std::string instrument_;
    MessageHandler on_message_;
    ix::WebSocket socket_;
};
