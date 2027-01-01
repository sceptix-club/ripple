#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "absl/strings/escaping.h"
#include "connections/core.h"
#include "connections/implementation/service_controller_router.h"
#include "nlohmann/json.hpp"

using namespace nearby::connections;
using nearby::ByteArray;
using Json = nlohmann::json;
using Clock = std::chrono::steady_clock;

constexpr char service[] = "com.ripple.mesh";
struct Peer {
  bool visible = false;
  bool pending = false;
  bool connected = false;
  int delay = 1;
  Clock::time_point retry{};
};

std::mutex state, output;
std::map<std::string, Peer> peers;

void emit(const Json& event) {
  std::lock_guard lock(output);
  std::cout << event.dump() << std::endl;
}

void retry(const std::string& id) {
  std::lock_guard lock(state);
  auto it = peers.find(id);
  if (it == peers.end()) return;
  auto& peer = it->second;
  if (peer.connected) emit({{"type", "disconnected"}, {"endpoint", id}});
  if (!peer.visible) {
    peers.erase(it);
    return;
  }
  peer.pending = peer.connected = false;
  peer.retry = Clock::now() + std::chrono::seconds(peer.delay);
  peer.delay = std::min(60, peer.delay * 2);
}

void check(Status status) {
  if (!status.Ok())
    std::_Exit(1);  // Supervisor restores discovery and replays the outbox.
}

int main(int argc, char** argv) {
  if (argc != 2 || std::string(argv[1]).size() != 32) return 2;
  ServiceControllerRouter router;
  Core core(&router);
  ConnectionListener listener;
  listener.initiated_cb = [&](const std::string& id,
                              const ConnectionResponseInfo&) {
    // This only opens the byte pipe. Python requires a verified HELLO/AUTH
    // exchange before sending or accepting routed traffic.
    {
      std::lock_guard lock(state);
      peers[id].pending = true;
    }
    PayloadListener payloads;
    payloads.payload_cb = [](absl::string_view from, Payload payload) {
      if (payload.GetType() != PayloadType::kBytes ||
          payload.AsBytes().size() > 8196)
        return;
      emit({{"type", "received"},
            {"endpoint", std::string(from)},
            {"packet", absl::Base64Escape(payload.AsBytes().AsStringView())}});
    };
    payloads.payload_progress_cb = [&](absl::string_view endpoint,
                                       const PayloadProgressInfo& progress) {
      if (progress.status == PayloadProgressInfo::Status::kFailure ||
          progress.status == PayloadProgressInfo::Status::kCanceled) {
        core.DisconnectFromEndpoint(endpoint, [](Status) {});
      }
    };
    core.AcceptConnection(id, std::move(payloads), [id](Status s) {
      if (!s.Ok()) retry(id);
    });
  };
  listener.accepted_cb = [](const std::string& id) {
    std::lock_guard lock(state);
    auto& peer = peers[id];
    peer.connected = true;
    peer.pending = false;
    peer.delay = 1;
    emit({{"type", "connected"}, {"endpoint", id}});
  };
  listener.rejected_cb = [](const std::string& id, Status) { retry(id); };
  listener.disconnected_cb = retry;
  ConnectionRequestInfo info{ByteArray(std::string(argv[1])), listener};
  AdvertisingOptions advertising{};
  advertising.strategy = Strategy::kP2pCluster;
  core.StartAdvertising(service, advertising, info, check);

  DiscoveryListener discovery;
  discovery.endpoint_found_cb = [](const std::string& id, const ByteArray&,
                                   const std::string& name) {
    if (name != service) return;
    std::lock_guard lock(state);
    peers[id].visible = true;
  };
  discovery.endpoint_lost_cb = [](const std::string& id) {
    std::lock_guard lock(state);
    auto& peer = peers[id];
    peer.visible = false;
    if (!peer.connected && !peer.pending) peers.erase(id);
  };
  DiscoveryOptions options{};
  options.strategy = Strategy::kP2pCluster;
  core.StartDiscovery(service, options, std::move(discovery), check);
  std::jthread dial([&](std::stop_token stop) {
    while (!stop.stop_requested()) {
      std::vector<std::string> due;
      {
        std::lock_guard lock(state);
        for (auto& [id, peer] : peers) {
          if (!peer.visible || peer.connected || peer.pending ||
              Clock::now() < peer.retry)
            continue;
          peer.pending = true;
          due.push_back(id);
        }
      }
      for (auto& id : due) {
        ConnectionOptions connection{};
        connection.strategy = Strategy::kP2pCluster;
        core.RequestConnection(id, info, connection, [id](Status s) {
          if (!s.Ok()) retry(id);
        });
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(250));
    }
  });

  for (std::string line; std::getline(std::cin, line);) {
    auto cmd = Json::parse(line, nullptr, false);
    if (!cmd.is_object() || !cmd["endpoint"].is_string()) continue;
    if (cmd["type"] == "disconnect") {
      core.DisconnectFromEndpoint(cmd["endpoint"].get<std::string>(),
                                  [](Status) {});
      continue;
    }
    if (cmd["type"] != "send" || !cmd["packet"].is_string()) continue;
    std::string raw;
    if (!absl::Base64Unescape(cmd["packet"].get<std::string>(), &raw) ||
        raw.empty() || raw.size() > 8196)
      continue;
    std::vector<std::string> destinations{cmd["endpoint"].get<std::string>()};
    core.SendPayload(destinations, Payload(ByteArray(std::move(raw))),
                     [&, id = destinations.front()](Status status) {
                       if (!status.Ok())
                         core.DisconnectFromEndpoint(id, [](Status) {});
                     });
  }
}
