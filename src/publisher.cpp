#include <chrono>
#include <string>
#include <sys/socket.h>
#include <sys/un.h>
#include <thread>
#include <unistd.h>
#include <iostream>
#include "messaging.h"

/* This application is responsible for publishing data. 
It will connect to the manager node
*/

int main() {
    const char* SOCKET_PATH = "/tmp/my_socket";

    // 1. Create the socket
    const int sockFd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (sockFd == -1) {
        std::cerr << "Socket error" << std::endl;
        return 1;
    }

    // 2. Set up the address struct (same path as server)
    sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    strncpy(addr.sun_path, SOCKET_PATH, sizeof(addr.sun_path) - 1);

    // 3. Connect
    // Retry for a few seconds so clients can be started alongside the manager
    int rc = -1;
    for (int attempt = 0; attempt < 50; ++attempt) {
        rc = connect(sockFd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
        if (rc == 0) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    if (rc == -1) {
        std::cerr << "Error on connect" << std::endl;
        close(sockFd);
        return 1;
    }

    // 4. Read/write data
    int i=0;
    while (true) {

        PublishMessage msg{};
        msg.msgType = MessageType::Publish;
        strcpy(msg.topic, "/abc");
        std::string text("Hello from the publisher " + std::to_string(i++));
        msg.msgLen = text.size();
        std::vector<char> payload(msg.msgLen);
        strcpy(payload.data(), text.c_str());

        write(sockFd, &msg.msgType, 1);
        writeExact(sockFd, msg.topic, sizeof(msg.topic));
        writeExact(sockFd, &msg.msgLen, sizeof(msg.msgLen));
        writeExact(sockFd, payload.data(), msg.msgLen);

        std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    }

    close(sockFd);
    return 0;
}