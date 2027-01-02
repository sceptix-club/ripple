// F13 byte bridge. Endpoint IDs are ephemeral handles, never peer identities.
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <map>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "absl/strings/escaping.h"
#include "connections/core.h"
#include "connections/implementation/service_controller_router.h"
#include "nlohmann/json.hpp"

using namespace nearby::connections;
using nearby::ByteArray;
using Json = nlohmann::json;

namespace {
std::mutex output;
std::mutex state;
std::map<std::string, std::string> challenges;
constexpr std::size_t kMaxFrame = 8196;  // Mesh F6, including the length prefix.
constexpr std::size_t kPeerHexLength = 32;
constexpr std::size_t kMaxCommand = 16384;
struct Transfer {
  std::string attempt;
  std::size_t bytes;
};
std::map<std::pair<std::string, int64_t>, Transfer> writes;

void emit(Json event) {
  std::lock_guard lock(output);
  std::cout << event.dump() << std::endl;
}

void complete(const std::string& endpoint, int64_t id, bool success) {
  std::lock_guard lock(state);
  auto it = writes.find({endpoint, id});
  if (it == writes.end()) return;
  emit({{"type", success ? "written" : "failed"}, {"endpoint", endpoint},
        {"attempt", it->second.attempt}, {"bytes", it->second.bytes}});
  writes.erase(it);
}

void lost(const std::string& endpoint) {
  std::lock_guard lock(state);
  challenges.erase(endpoint);
  std::erase_if(writes, [&](const auto& item) {
    return item.first.first == endpoint;
  });
  emit({{"type", "disconnected"}, {"endpoint", endpoint}});
}

PayloadListener receiver() {
  PayloadListener result;
  result.payload_cb = [](absl::string_view endpoint, Payload payload) {
    if (payload.GetType() != PayloadType::kBytes) return;
    const auto& bytes = payload.AsBytes();
    if (bytes.size() == 0 || bytes.size() > kMaxFrame) return;
    emit({{"type", "received"}, {"endpoint", std::string(endpoint)},
          {"packet", absl::Base64Escape(bytes.AsStringView())}});
  };
  result.payload_progress_cb = [](absl::string_view endpoint,
                                  const PayloadProgressInfo& progress) {
    using State = PayloadProgressInfo::Status;
    if (progress.status != State::kInProgress)
      complete(std::string(endpoint), progress.payload_id,
               progress.status == State::kSuccess);
  };
  return result;
}

ConnectionRequestInfo request(const std::string& name) {
  ConnectionListener listener;
  listener.initiated_cb = [](const std::string& endpoint,
                             const ConnectionResponseInfo& info) {
    std::lock_guard lock(state);
    auto response = info;
    auto digits = response.GetAuthenticationDigits();
    challenges[endpoint] = digits;
    emit({{"type", "initiated"}, {"endpoint", endpoint},
          {"token", digits}});
  };
  listener.accepted_cb = [](const std::string& endpoint) {
    emit({{"type", "connected"}, {"endpoint", endpoint}});
  };
  listener.rejected_cb = [](const std::string& endpoint, Status) { lost(endpoint); };
  listener.disconnected_cb = lost;
  return {ByteArray(name), std::move(listener)};
}
}  // namespace

int main(int argc, char** argv) {
  if (argc != 2 || std::string(argv[1]).size() != kPeerHexLength) return 2;
  const std::string name(argv[1]);
  ServiceControllerRouter router;
  Core core(&router);
  constexpr char service[] = "com.ripple.mesh";
  AdvertisingOptions advertising;
  advertising.strategy = Strategy::kP2pCluster;
  DiscoveryOptions discovery;
  discovery.strategy = Strategy::kP2pCluster;
  DiscoveryListener found;
  found.endpoint_found_cb = [](const std::string& id, const ByteArray&,
                               const std::string&) {
    emit({{"type", "found"}, {"endpoint", id}});
  };
  found.endpoint_lost_cb = [](const std::string& id) {
    emit({{"type", "lost"}, {"endpoint", id}});
  };
  auto report = [](Status status) {
    if (!status.Ok()) emit({{"type", "radio_error"}, {"endpoint", ""}});
  };
  core.StartAdvertising(service, advertising, request(name), report);
  core.StartDiscovery(service, discovery, std::move(found), report);
  std::string line;
  while (std::getline(std::cin, line)) {
    if (line.size() > kMaxCommand) continue;
    auto msg = Json::parse(line, nullptr, false);
    if (!msg.is_object() || !msg["endpoint"].is_string() ||
        !msg["type"].is_string()) continue;
    auto id = msg["endpoint"].get<std::string>();
    auto done = [id](Status status) { if (!status.Ok()) lost(id); };
    if (msg["type"] == "connect") {
      core.RequestConnection(id, request(name), ConnectionOptions{}, done);
    } else if (msg["type"] == "disconnect") {
      core.DisconnectFromEndpoint(id, report);
    } else if (msg["type"] == "accept" || msg["type"] == "reject") {
      bool accept = false;
      {
        std::lock_guard lock(state);
        auto it = challenges.find(id);
        if (it == challenges.end()) continue;
        accept = msg["type"] == "accept" && !it->second.empty() &&
                 msg["token"] == it->second;
        challenges.erase(it);
      }
      if (accept) core.AcceptConnection(id, receiver(), done);
      else core.RejectConnection(id, report);
    } else if (msg["type"] == "send" && msg["packet"].is_string() &&
               msg["attempt"].is_string()) {
      std::string data;
      if (!absl::Base64Unescape(msg["packet"].get<std::string>(), &data) ||
          data.empty() || data.size() > kMaxFrame) continue;
      const auto size = data.size();
      Payload payload{ByteArray(std::move(data))};
      const auto pid = payload.GetId();
      {
        std::lock_guard lock(state);
        writes[{id, pid}] = {msg["attempt"].get<std::string>(), size};
      }
      core.SendPayload(std::vector<std::string>{id}, std::move(payload),
                       [id, pid](Status status) {
                         if (!status.Ok()) complete(id, pid, false);
                       });
    }
  }
  return 0;
}
