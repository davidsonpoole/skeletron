#include <mutex>
#include <sys/socket.h>
#include <sys/un.h>
#include <netinet/in.h>
#include <unistd.h>
#include <thread>
#include <vector>
#include <atomic>
#include <iostream>
#include <map>
#include <set>
#include "messaging.h"

const char* SOCKET_PATH = "/tmp/my_socket";
static std::atomic running{true};

// Topic manager stuff
static std::mutex topicLock;
static std::map<std::string, std::set<int>> topicToSubscribers;
static std::map<std::string, std::set<int>> topicToPublishers;

static std::map<int, std::set<std::string>> clientToSubscribedTopic;

static void disconnect(int fd) {

    std::lock_guard lock(topicLock);

    if (clientToSubscribedTopic.find(fd) != clientToSubscribedTopic.end()) {

        auto& s = clientToSubscribedTopic[fd];

        for (auto& topic : s) {
            topicToSubscribers[topic].erase(fd);
            if (topicToSubscribers[topic].empty()) {
                topicToSubscribers.erase(topic);
            }
            topicToPublishers[topic].erase(fd);
            if (topicToPublishers[topic].empty()) {
                topicToPublishers.erase(topic);
            }
        }

        clientToSubscribedTopic.erase(fd);
    }

    close(fd);

    std::cout << "Client disconnected (fd=" << fd << ")" << std::endl;
}

static void unsubscribe(int fd, const char* topic) {

    std::lock_guard topicL(topicLock);

    topicToSubscribers[topic].erase(fd);

    clientToSubscribedTopic[fd].erase(topic);

    // might be unnecessary
    if (clientToSubscribedTopic[fd].empty()) {
        clientToSubscribedTopic.erase(fd);
    }
}

static bool handlePublish(PublishMessage& msg, int client_fd) {
    // read entire message
    read_exact(client_fd, msg.topic, sizeof(msg.topic));
    read_exact(client_fd, &msg.msgLen, sizeof(msg.msgLen));
    std::vector<std::byte> payload(msg.msgLen);
    if (!read_exact(client_fd, payload.data(), msg.msgLen)) return false;

    // find all subscribers
    std::lock_guard lock(topicLock);
    if (topicToSubscribers.find(msg.topic) == topicToSubscribers.end()) {
        return true;
    }

    auto& v = topicToSubscribers[msg.topic];

    for (auto sub_fd : v) {
        // write to subscriber fd
        write(sub_fd, &msg.msgType, 1);
        write(sub_fd, msg.topic, sizeof(msg.topic));
        write(sub_fd, &msg.msgLen, sizeof(msg.msgLen));
        write(sub_fd, payload.data(), msg.msgLen);
    }
    return true;
}

static bool handleSubscribe(SubscribeMessage& msg, int client_fd) {
    read_exact(client_fd, msg.topic, sizeof(msg.topic));
    read_exact(client_fd, &msg.msgLen, sizeof(msg.msgLen));
    if (msg.msgLen != 0) {
        std::cerr << "Subscribe messages must have msgLen of 0!" << std::endl;
        return false;
    }

    std::lock_guard<std::mutex> topicL(topicLock);
    topicToSubscribers[msg.topic].insert(client_fd);
    clientToSubscribedTopic[client_fd].insert(msg.topic);

    std::cout << "Client " << client_fd << " subscribed to topic \"" << msg.topic << "\"" << std::endl;
    return true;
}

static bool handleUnsubscribe(UnsubscribeMessage& msg, int client_fd) {
    read_exact(client_fd, msg.topic, sizeof(msg.topic));
    read_exact(client_fd, &msg.msgLen, sizeof(msg.msgLen));
    if (msg.msgLen != 0) {
        std::cerr << "Unsubscribe messages must have msgLen of 0!" << std::endl;
        return false;
    }

    unsubscribe(client_fd, msg.topic);

    std::cout << "Client " << client_fd << " unsubscribed from topic \"" << msg.topic << "\"" << std::endl;
    return true;

}

static void handleClient(const int clientFd) {
    SubscribeMessage subscribeMsg{};
    UnsubscribeMessage unsubscribeMsg{};
    PublishMessage publishMsg{};
    while (running) {
        MessageType msgType;
        if (read(clientFd, &msgType, 1) == 0) {
            std::cout << "Client disconnected" << std::endl;
            disconnect(clientFd);
            return;
        }

        switch (msgType) {
            case MessageType::Publish:
                // publish
                if (!handlePublish(publishMsg, clientFd)) {
                    disconnect(clientFd);
                    return;
                }
                break;
            case MessageType::Subscribe:
                // subscribe
                if (!handleSubscribe(subscribeMsg, clientFd)) {
                    disconnect(clientFd);
                    return;
                }
                break;
            case MessageType::Unsubscribe:
                // unsubscribe
                if (!handleUnsubscribe(unsubscribeMsg, clientFd)) {
                    disconnect(clientFd);
                    return;
                }
                break;
            default:
                // disconnect client
                std::cerr << "Unknown message type" << std::endl;
                disconnect(clientFd);
                return;
        }
    }
    disconnect(clientFd);
}

static void runAcceptLoop(const int fd) {

    while (running) {
        int clientFd = ::accept(fd, nullptr, nullptr);
        if (clientFd == -1) {
            std::cerr << "Error on accept" << std::endl; 
            continue; // don't crash the whole server on one bad accept
        }

        std::cout << "New client connected (fd=" << clientFd << ")" << std::endl;
        std::thread(handleClient, clientFd).detach();
    }
}

int main() {
    int unixFd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (unixFd == -1) {
        std::cerr << "Socket error" << std::endl; 
        return 1; 
    }

    sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    strncpy(addr.sun_path, SOCKET_PATH, sizeof(addr.sun_path) - 1);

    unlink(SOCKET_PATH);

    if (bind(unixFd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == -1) {
        std::cerr << "Error on bind" << std::endl; 
        close(unixFd);
        return 1;
    }

    if (listen(unixFd, /*backlog=*/16) == -1) {
        std::cerr << "Error on listen" << std::endl; 
        close(unixFd);
        return 1;
    }

    std::cout << "Listening on " << SOCKET_PATH << std::endl;

    int inetFd = socket(AF_INET, SOCK_STREAM, 0);
    if (inetFd == -1) {
        std::cerr << "Socket error" << std::endl; 
        return 1; 
    }

    sockaddr_in inetAddr{};
    inetAddr.sin_family = AF_INET;
    inetAddr.sin_port = htons(7001);
    inetAddr.sin_addr.s_addr = INADDR_ANY;

    if (bind(inetFd, reinterpret_cast<sockaddr*>(&inetAddr), sizeof(inetAddr)) == -1) {
        std::cerr << "Error on bind" << std::endl; 
        close(inetFd);
        return 1;
    }

    if (listen(inetFd, /*backlog=*/16) == -1) {
        std::cerr << "Error on listen" << std::endl; 
        close(inetFd);
        return 1;
    }

    std::cout << "Listening on " << ntohs(inetAddr.sin_port) << std::endl;

    std::thread unix_thread(runAcceptLoop, unixFd);
    std::thread inet_thread(runAcceptLoop, inetFd);

    unix_thread.join();
    inet_thread.join();

    close(unixFd);
    close(inetFd);
    unlink(SOCKET_PATH);
    return 0;
}
