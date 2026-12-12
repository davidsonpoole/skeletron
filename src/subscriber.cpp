#include <chrono>
#include <sys/socket.h>
#include <sys/un.h>
#include <thread>
#include <unistd.h>
#include <iostream>
#include "messaging.h"

/* This application is responsible for subscribing to data. 
It will connect to the manager node
*/

int main() {
    constexpr auto SOCKET_PATH = "/tmp/my_socket";

    // 1. Create the socket
    int sock_fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (sock_fd == -1) {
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
        rc = connect(sock_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
        if (rc == 0) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    if (rc == -1) {
        std::cerr << "Error on connect" << std::endl;
        close(sock_fd);
        return 1;
    }

    // 4. Send subscribe message

    SubscribeMessage msg{};
    msg.msgType = MessageType::Subscribe;
    strcpy(msg.topic, "/abc");
    msg.msgLen = 0;
    write(sock_fd, &msg.msgType, 1);
    writeExact(sock_fd, msg.topic, sizeof(msg.topic));
    writeExact(sock_fd, &msg.msgLen, sizeof(msg.msgLen));

    // 5. Read/write data

    while (true) {
        
        if (read(sock_fd, &msg.msgType, 1) == 0) {
            break;
        }
        read_exact(sock_fd, msg.topic, sizeof(msg.topic));
        read_exact(sock_fd, &msg.msgLen, sizeof(msg.msgLen));
        std::vector<std::byte> payload(msg.msgLen);
        read_exact(sock_fd, payload.data(), msg.msgLen);

        std::cout << "Message received. Topic=" << msg.topic << " msg=" << payload.data() << std::endl;
    }

    close(sock_fd);
    return 0;
}
