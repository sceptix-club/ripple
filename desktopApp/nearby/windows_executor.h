#pragma once

#include <condition_variable>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>

#include "absl/time/clock.h"
#include "absl/time/time.h"
#include "internal/platform/runnable.h"

namespace nearby::windows {

// The public Windows SingleThreadExecutor references an unpublished executor.
// Keep task state alive if a callback destroys its own executor.
class WindowsExecutor {
  struct State {
    std::mutex mutex;
    std::condition_variable ready;
    std::multimap<absl::Time, Runnable> tasks;
    bool stopped = false;
    std::thread::id worker;
  };

 public:
  ~WindowsExecutor() { Shutdown(); }

  bool Start() {
    worker_ = std::thread([state = state_] {
      std::unique_lock lock(state->mutex);
      state->worker = std::this_thread::get_id();
      while (!state->stopped || !state->tasks.empty()) {
        if (state->tasks.empty()) {
          state->ready.wait(lock);
          continue;
        }
        auto next = state->tasks.begin();
        auto delay = next->first - absl::Now();
        if (delay > absl::ZeroDuration()) {
          state->ready.wait_for(lock, absl::ToChronoNanoseconds(delay));
          continue;
        }
        auto task = std::move(next->second);
        state->tasks.erase(next);
        lock.unlock();
        task();
        task = nullptr;
        lock.lock();
      }
      state->worker = {};
    });
    return true;
  }

  bool Schedule(Runnable task) {
    return ScheduleAt(absl::Now(), std::move(task));
  }

  bool ScheduleAt(absl::Time when, Runnable task) {
    std::lock_guard lock(state_->mutex);
    if (!task || state_->stopped) return false;
    state_->tasks.emplace(when, std::move(task));
    state_->ready.notify_one();
    return true;
  }

  bool IsRunningOnExecutor() const {
    std::lock_guard lock(state_->mutex);
    return state_->worker == std::this_thread::get_id();
  }

  void Shutdown() {
    std::multimap<absl::Time, Runnable> cancelled;
    {
      std::lock_guard lock(state_->mutex);
      if (state_->stopped) return;
      state_->stopped = true;
      // Drain ready work and cancel timers that have not fired.
      auto& tasks = state_->tasks;
      while (!tasks.empty() && tasks.rbegin()->first > absl::Now()) {
        cancelled.insert(tasks.extract(std::prev(tasks.end())));
      }
    }
    state_->ready.notify_one();
    if (!worker_.joinable()) return;
    if (worker_.get_id() == std::this_thread::get_id())
      worker_.detach();
    else
      worker_.join();
  }

 private:
  std::shared_ptr<State> state_ = std::make_shared<State>();
  std::thread worker_;
};

}  // namespace nearby::windows
