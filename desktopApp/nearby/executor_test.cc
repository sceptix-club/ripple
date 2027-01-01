#include <atomic>
#include <chrono>
#include <future>

#include "connections/ripple/windows_executor.h"

int main() {
  nearby::windows::WindowsExecutor executor;
  std::promise<bool> completed;
  auto result = completed.get_future();
  std::atomic<bool> cancelled = false;
  if (!executor.Start() || executor.IsRunningOnExecutor()) return 1;
  if (!executor.ScheduleAt(absl::Now() + absl::Minutes(1),
                           [&] { cancelled = true; }))
    return 2;
  if (!executor.Schedule(
          [&] { completed.set_value(executor.IsRunningOnExecutor()); }))
    return 3;
  if (result.wait_for(std::chrono::seconds(3)) != std::future_status::ready ||
      !result.get())
    return 4;
  std::atomic<bool> drained = false;
  if (!executor.Schedule([&] { drained = true; })) return 6;
  executor.Shutdown();
  if (!drained) return 7;
  return cancelled || executor.Schedule([] {}) ? 5 : 0;
}
