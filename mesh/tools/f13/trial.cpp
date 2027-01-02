// Interactive Nearby trial only. Reject all application data.
#include <atomic>
#include <cstring>
#include <iostream>
#include <map>
#include <mutex>
#include <string>
#include <openssl/sha.h>
#include "connections/c/nc.h"

namespace {
std::mutex lock;
std::map<int, std::string> pending;
std::atomic<int64_t> next_id{1};

void result(NC_STATUS status, void*) {
    if (status != NC_STATUS_SUCCESS) std::cerr << "Nearby error " << status << '\n';
}

void closed(NC_INSTANCE, int endpoint, void*) {
    std::lock_guard<std::mutex> guard(lock);
    pending.erase(endpoint);
    std::cout << "Connection closed" << std::endl;
}

void initiated(NC_INSTANCE service, int endpoint, const NC_CONNECTION_RESPONSE_INFO* info, void*) {
    auto token = info->raw_authentication_token;
    if (!token.data || !token.size) {
        NcRejectConnection(service, endpoint, result, nullptr);
        return;
    }
    unsigned char digest[SHA256_DIGEST_LENGTH];
    if (!SHA256(reinterpret_cast<unsigned char*>(token.data), token.size, digest)) {
        NcRejectConnection(service, endpoint, result, nullptr);
        return;
    }
    std::string code;
    for (int i = 0; i < 4; ++i) {
        code += "0123456789abcdef"[digest[i] >> 4];
        code += "0123456789abcdef"[digest[i] & 15];
    }
    std::lock_guard<std::mutex> guard(lock);
    pending[endpoint] = code;
    std::cout << "Compare " << code << " on phone. Type the matching code to accept, or quit." << std::endl;
}

void received(NC_INSTANCE service, int endpoint, const NC_PAYLOAD* payload, void*) {
    if (payload->type != NC_PAYLOAD_TYPE_BYTES) return;
    const auto bytes = payload->content.bytes.content;
    const char prefix[] = {0, 0, 0, 6, 1, 3};
    if (bytes.size != 10 || !bytes.data || std::memcmp(prefix, bytes.data, sizeof prefix)) return;
    char pong[10];
    std::memcpy(pong, bytes.data, sizeof pong);
    pong[5] = 4;
    NC_PAYLOAD reply{};
    reply.id = next_id++;
    reply.type = NC_PAYLOAD_TYPE_BYTES;
    reply.direction = NC_PAYLOAD_DIRECTION_OUTGOING;
    reply.content.bytes.content = {sizeof pong, pong};
    std::cout << "PING received, submitting PONG" << std::endl;
    NcSendPayload(service, 1, &endpoint, &reply, result, nullptr);
}
}

int main() {
    auto service = NcCreateService();
    if (!service) return 1;
    char name[] = "Ripple-F13";
    char id[] = "com.ripple.mesh";
    NC_DATA service_id{sizeof id - 1, id};
    NC_ADVERTISING_OPTIONS options{};
    options.common_options.strategy.type = NC_STRATEGY_TYPE_P2P_CLUSTER;
    for (auto medium : {NC_MEDIUM_BLE, NC_MEDIUM_BLUETOOTH, NC_MEDIUM_WIFI_LAN}) {
        options.common_options.allowed_mediums[medium] = true;
    }
    options.enable_bluetooth_listening = true;
    NC_CONNECTION_REQUEST_INFO callbacks{};
    callbacks.endpoint_info = {sizeof name - 1, name};
    callbacks.initiated_callback = initiated;
    callbacks.accepted_callback = [](NC_INSTANCE, int, void*) { std::cout << "Connected" << std::endl; };
    callbacks.rejected_callback = [](NC_INSTANCE s, int e, NC_STATUS, void*) { closed(s,e,nullptr); };
    callbacks.disconnected_callback = closed;
    callbacks.bandwidth_changed_callback = [](NC_INSTANCE, int, NC_MEDIUM, void*) {};
    NcStartAdvertising(service, &service_id, &options, &callbacks, result, nullptr);
    NC_PAYLOAD_LISTENER listener{};
    listener.received_callback = received;
    listener.progress_updated_callback = [](NC_INSTANCE, int, const NC_PAYLOAD_PROGRESS_INFO*, void*) {};
    std::string line;
    while (std::getline(std::cin, line) && line != "quit") {
        int endpoint = 0;
        {
            std::lock_guard<std::mutex> guard(lock);
            auto match = pending.end();
            for (auto it = pending.begin(); it != pending.end(); ++it) {
                if (it->second != line) continue;
                if (match != pending.end()) { match = pending.end(); break; }
                match = it;
            }
            if (match == pending.end()) {
                std::cerr << "No unique pending match" << std::endl;
                continue;
            }
            endpoint = match->first;
            pending.erase(match);
        }
        NcAcceptConnection(service, endpoint, listener, result, nullptr);
    }
    NcCloseService(service);
}
