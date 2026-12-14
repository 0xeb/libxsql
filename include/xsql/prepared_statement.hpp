// Copyright (c) 2024-2026 Elias Bachaalany
// SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
#pragma once

// Experimental local publication primitive. No query_script/HTTP integration.
// All access to a frame and its writers must be serialized by the caller.
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>
#include <xsql/statement_extensions.hpp>

namespace xsql::experimental {

enum class PreparedStatus {
  ok,
  uninitialized,
  invalid_state,
  invalid_value,
  duplicate_namespace,
  allocation_failure,
  aggregate_limit,
  capacity_exceeded,
  invalid_bytes,
  sealed,
  writer_in_use,
  revoked
};
enum class PreparedSlotState {
  missing,
  prepared,
  armed,
  dispatch_possible,
  finished,
  aborted_before_dispatch,
  uncertain
};
enum class PreparedOuterOutcome {
  ready,
  running,
  success,
  sql_error,
  executor_exception
};

struct PreparedBytes {
  const std::uint8_t *data = nullptr;
  std::size_t size = 0;
};

namespace prepared_detail {
// The pinned JSON destructor allocates a flattening stack for nonempty
// containers. Drain our bounded owned trees first, including during OOM unwind.
inline void drain(json &value) noexcept {
  if (value.is_structured()) {
    for (auto &child : value)
      drain(child);
    value.clear();
  }
}
inline void clone(const json &source, json &target) {
  drain(target);
  target = nullptr;
  if (source.is_object()) {
    target = json::object();
    for (auto it = source.begin(); it != source.end(); ++it)
      clone(it.value(), target[it.key()]);
  } else if (source.is_array()) {
    target = json::array();
    for (const auto &child : source) {
      target.emplace_back(nullptr);
      clone(child, target.back());
    }
  } else if (source.is_string()) {
    target = source.get_ref<const std::string &>();
  } else if (source.is_boolean()) {
    target = source.get<bool>();
  } else if (source.is_number_unsigned()) {
    target = source.get<json::number_unsigned_t>();
  } else if (source.is_number_integer()) {
    target = source.get<json::number_integer_t>();
  } else if (source.is_number_float()) {
    target = source.get<json::number_float_t>();
  }
}
struct OwnedJson {
  json value;
  OwnedJson() = default;
  OwnedJson(const OwnedJson &) = delete;
  OwnedJson &operator=(const OwnedJson &) = delete;
  ~OwnedJson() { drain(value); }
};
inline bool valid_name(std::string_view name) noexcept {
  auto letter = [](char c) {
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
  };
  if (name.empty() || name.size() > 128 || !letter(name.front()))
    return false;
  for (char c : name)
    if (!letter(c) && !(c >= '0' && c <= '9') && c != '_' && c != '-' &&
        c != '.')
      return false;
  const auto version = name.rfind(".v");
  if (version == std::string_view::npos || version + 2 >= name.size() ||
      name[version + 2] < '1' || name[version + 2] > '9')
    return false;
  for (std::size_t i = version + 3; i < name.size(); ++i)
    if (name[i] < '0' || name[i] > '9')
      return false;
  return true;
}
inline bool bounded(const json &value, std::size_t depth, std::size_t &nodes,
                    std::size_t &bytes) noexcept {
  if (depth > 16 || ++nodes > 4096 || value.is_binary() || value.is_discarded())
    return false;
  if (value.is_number_float() && !std::isfinite(value.get<double>()))
    return false;
  auto charge = [&](std::size_t count) {
    if (count > StatementExtensions::max_bytes - bytes)
      return false;
    bytes += count;
    return true;
  };
  if (value.is_string() && !charge(value.get_ref<const std::string &>().size()))
    return false;
  if (value.is_object())
    for (auto it = value.begin(); it != value.end(); ++it)
      if (!charge(it.key().size()))
        return false;
  if (value.is_structured())
    for (const auto &child : value)
      if (!bounded(child, depth + 1, nodes, bytes))
        return false;
  return true;
}
struct Slot {
  std::string name;
  std::vector<std::uint8_t> raw;
  std::string *encoded = nullptr;
  json::number_unsigned_t *used = nullptr;
  std::uint64_t epoch = 1;
  PreparedSlotState phase = PreparedSlotState::prepared;
};
struct State {
  json values = json::object();
  std::vector<Slot> slots;
  bool owner_alive = true;
  bool sealed = false;
  bool exported = false;
  PreparedOuterOutcome outer = PreparedOuterOutcome::ready;
  ~State() { drain(values); }
};

inline void encode(Slot &slot, PreparedBytes bytes) noexcept {
  if (bytes.size)
    std::memmove(slot.raw.data(), bytes.data, bytes.size);
  if (slot.raw.size() > bytes.size)
    std::memset(slot.raw.data() + bytes.size, 0, slot.raw.size() - bytes.size);
  constexpr char alphabet[] =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  auto &out = *slot.encoded;
  std::size_t dst = 0;
  for (std::size_t src = 0; src < slot.raw.size(); src += 3) {
    const auto left = slot.raw.size() - src;
    const unsigned a = slot.raw[src];
    const unsigned b = left > 1 ? slot.raw[src + 1] : 0;
    const unsigned c = left > 2 ? slot.raw[src + 2] : 0;
    out[dst++] = alphabet[a >> 2];
    out[dst++] = alphabet[((a & 3) << 4) | (b >> 4)];
    out[dst++] = left > 1 ? alphabet[((b & 15) << 2) | (c >> 6)] : '=';
    out[dst++] = left > 2 ? alphabet[c & 63] : '=';
  }
  *slot.used = static_cast<json::number_unsigned_t>(bytes.size);
}

inline void revoke(Slot &slot) noexcept {
  if (slot.phase == PreparedSlotState::armed ||
      slot.phase == PreparedSlotState::dispatch_possible) {
    slot.phase = slot.phase == PreparedSlotState::dispatch_possible
                     ? PreparedSlotState::uncertain
                     : PreparedSlotState::aborted_before_dispatch;
    ++slot.epoch; // Each slot can be armed/revoked only once.
  }
}
} // namespace prepared_detail

class PreparedStatementFrame;

// A terminal, immutable lifetime pin. Only a frame can mint one; it carries no
// writer authority or guarantee of serialization/network delivery.
class FrozenStatementExtensions {
  friend class PreparedStatementFrame;
  friend PreparedStatus adopt_frozen_extensions(
      StatementExtensions &, FrozenStatementExtensions &&) noexcept;
  std::shared_ptr<const json> values_;
  PreparedOuterOutcome outcome_ = PreparedOuterOutcome::ready;

public:
  FrozenStatementExtensions() noexcept = default;
  FrozenStatementExtensions(const FrozenStatementExtensions &) = delete;
  FrozenStatementExtensions &operator=(const FrozenStatementExtensions &) = delete;
  FrozenStatementExtensions(FrozenStatementExtensions &&other) noexcept
      : values_(std::move(other.values_)), outcome_(other.outcome_) {
    other.outcome_ = PreparedOuterOutcome::ready;
  }
  FrozenStatementExtensions &operator=(FrozenStatementExtensions &&) = delete;
  bool empty() const noexcept { return !values_; }
  const json *value() const noexcept { return values_.get(); }
  PreparedOuterOutcome outcome() const noexcept { return outcome_; }
};

// Failure never consumes source or replaces destination. All siblings must
// already have been admitted by the frame before dispatch.
inline PreparedStatus adopt_frozen_extensions(
    StatementExtensions &destination,
    FrozenStatementExtensions &&source) noexcept {
  if (!source.values_ || destination.frozen_ || !destination.values_.empty())
    return PreparedStatus::invalid_state;
  // The only ordinary storage being released is empty. Keep null storage so
  // subsequent frozen copies/moves do not allocate an unused JSON object.
  json empty;
  destination.values_.swap(empty);
  destination.frozen_ = std::move(source.values_);
  source.outcome_ = PreparedOuterOutcome::ready;
  return PreparedStatus::ok;
}

class PreparedOpaqueWriter {
  friend class PreparedStatementFrame;
  std::shared_ptr<prepared_detail::State> state_;
  std::size_t index_ = 0;
  std::uint64_t epoch_ = 0;

  prepared_detail::Slot *active() noexcept {
    if (!state_ || !state_->owner_alive)
      return nullptr;
    auto &slot = state_->slots[index_];
    if (slot.epoch != epoch_ ||
        (slot.phase != PreparedSlotState::armed &&
         slot.phase != PreparedSlotState::dispatch_possible))
      return nullptr;
    return &slot;
  }

public:
  PreparedOpaqueWriter() noexcept = default;
  PreparedOpaqueWriter(const PreparedOpaqueWriter &) = delete;
  PreparedOpaqueWriter &operator=(const PreparedOpaqueWriter &) = delete;
  PreparedOpaqueWriter(PreparedOpaqueWriter &&other) noexcept
      : state_(std::move(other.state_)), index_(other.index_),
        epoch_(other.epoch_) {}
  PreparedOpaqueWriter &operator=(PreparedOpaqueWriter &&) = delete;
  ~PreparedOpaqueWriter() { abort(); }

  // Mark possible dispatch BEFORE invoking a provider. Once marked, unwinding
  // retains the last completed payload (initially the provider's unknown
  // skeleton).
  PreparedStatus begin_dispatch() noexcept {
    auto *slot = active();
    if (!slot)
      return PreparedStatus::revoked;
    if (slot->phase != PreparedSlotState::armed)
      return PreparedStatus::invalid_state;
    slot->phase = PreparedSlotState::dispatch_possible;
    return PreparedStatus::ok;
  }
  PreparedStatus publish(PreparedBytes bytes) noexcept {
    auto *slot = active();
    if (!slot)
      return PreparedStatus::revoked;
    if (!bytes.data && bytes.size)
      return PreparedStatus::invalid_bytes;
    if (bytes.size > slot->raw.size())
      return PreparedStatus::capacity_exceeded;
    prepared_detail::encode(*slot, bytes);
    return PreparedStatus::ok;
  }
  PreparedStatus finish() noexcept {
    auto *slot = active();
    if (!slot)
      return PreparedStatus::revoked;
    slot->phase = PreparedSlotState::finished;
    ++slot->epoch;
    return PreparedStatus::ok;
  }
  PreparedStatus abort() noexcept {
    auto *slot = active();
    if (!slot)
      return PreparedStatus::revoked;
    prepared_detail::revoke(*slot);
    return PreparedStatus::ok;
  }
};

// Caller owns this frame BEFORE calling any executor, and retains it on
// failure. Writers pin storage but cannot keep write authority after owner
// destruction. No copy/replacement/reset API; move construction preserves
// logical identity.
class PreparedStatementFrame {
  std::shared_ptr<prepared_detail::State> state_;

  std::size_t find(std::string_view name) const noexcept {
    for (std::size_t i = 0; i < state_->slots.size(); ++i)
      if (state_->slots[i].name == name)
        return i;
    return state_->slots.size();
  }
  bool admitted(const json &candidate) const {
    prepared_detail::OwnedJson owned;
    prepared_detail::clone(candidate, owned.value);
    auto &budget = owned.value;
    for (const auto &slot : state_->slots)
      budget.at(slot.name).at("used_bytes") =
          static_cast<json::number_unsigned_t>(slot.raw.size());
    if (!budget.is_object() || budget.size() > 16)
      return false;
    for (auto it = budget.begin(); it != budget.end(); ++it)
      if (!prepared_detail::valid_name(it.key()) || !it.value().is_object())
        return false;
    std::size_t nodes = 0, bytes = 0;
    return prepared_detail::bounded(budget, 1, nodes, bytes) &&
           budget.dump().size() <= StatementExtensions::max_bytes;
  }
  void revoke_all() noexcept {
    for (auto &slot : state_->slots)
      prepared_detail::revoke(slot);
  }

public:
  PreparedStatementFrame() noexcept = default;
  PreparedStatementFrame(const PreparedStatementFrame &) = delete;
  PreparedStatementFrame &operator=(const PreparedStatementFrame &) = delete;
  PreparedStatementFrame(PreparedStatementFrame &&other) noexcept
      : state_(std::move(other.state_)) {}
  PreparedStatementFrame &operator=(PreparedStatementFrame &&) = delete;
  ~PreparedStatementFrame() {
    if (state_) {
      revoke_all();
      state_->owner_alive = false;
    }
  }

  // Fallible preparation only. Failed calls leave the existing frame unchanged.
  PreparedStatus initialize() noexcept {
    if (state_)
      return PreparedStatus::invalid_state;
    try {
      state_ = std::make_shared<prepared_detail::State>();
      return PreparedStatus::ok;
    } catch (const std::bad_alloc &) {
      return PreparedStatus::allocation_failure;
    } catch (...) {
      return PreparedStatus::invalid_value;
    }
  }
  PreparedStatus initialize(const StatementExtensions &baseline) noexcept {
    if (state_)
      return PreparedStatus::invalid_state;
    std::size_t nodes = 0, bytes = 0;
    if (!prepared_detail::bounded(baseline.value(), 1, nodes, bytes))
      return PreparedStatus::aggregate_limit;
    try {
      auto pending = std::make_shared<prepared_detail::State>();
      prepared_detail::clone(baseline.value(), pending->values);
      state_ = std::move(pending);
      return PreparedStatus::ok;
    } catch (const std::bad_alloc &) {
      return PreparedStatus::allocation_failure;
    } catch (...) {
      return PreparedStatus::invalid_value;
    }
  }
  PreparedStatus set(const std::string &name, const json &value) noexcept {
    if (!state_)
      return PreparedStatus::uninitialized;
    if (state_->sealed)
      return PreparedStatus::sealed;
    if (!prepared_detail::valid_name(name))
      return PreparedStatus::aggregate_limit;
    if (!value.is_object())
      return PreparedStatus::invalid_value;
    if (find(name) != state_->slots.size())
      return PreparedStatus::duplicate_namespace;
    std::size_t nodes = 0, bytes = 0;
    if (!prepared_detail::bounded(value, 2, nodes, bytes))
      return PreparedStatus::aggregate_limit;
    try {
      prepared_detail::OwnedJson pending;
      prepared_detail::clone(state_->values, pending.value);
      prepared_detail::clone(value, pending.value[name]);
      if (!admitted(pending.value))
        return PreparedStatus::aggregate_limit;
      state_->values.swap(pending.value);
      return PreparedStatus::ok;
    } catch (const std::bad_alloc &) {
      return PreparedStatus::allocation_failure;
    } catch (...) {
      return PreparedStatus::invalid_value;
    }
  }

  PreparedStatus prepare_opaque(const std::string &name, std::size_t capacity,
                                PreparedBytes initial = {}) noexcept {
    if (!state_)
      return PreparedStatus::uninitialized;
    if (state_->sealed)
      return PreparedStatus::sealed;
    if (!prepared_detail::valid_name(name))
      return PreparedStatus::aggregate_limit;
    if (!initial.data && initial.size)
      return PreparedStatus::invalid_bytes;
    if (initial.size > capacity || capacity > StatementExtensions::max_bytes)
      return PreparedStatus::capacity_exceeded;
    if (state_->values.contains(name))
      return PreparedStatus::duplicate_namespace;
    try {
      prepared_detail::Slot slot;
      slot.name = name;
      slot.raw.resize(capacity, 0);
      const auto extent = 4 * ((capacity + 2) / 3); // capacity already bounded.
      prepared_detail::OwnedJson pending;
      prepared_detail::clone(state_->values, pending.value);
      auto &wrapper = pending.value[name];
      wrapper = json::object();
      wrapper["encoding"] = "base64";
      wrapper["used_bytes"] = static_cast<json::number_unsigned_t>(capacity);
      wrapper["data"] = std::string(extent, 'A');
      if (!admitted(pending.value))
        return PreparedStatus::aggregate_limit;
      slot.encoded = &wrapper.at("data").get_ref<std::string &>();
      slot.used = wrapper.at("used_bytes").get_ptr<json::number_unsigned_t *>();
      prepared_detail::encode(slot, initial);
      // If vector allocation fails, pending and slot are discarded; no commit.
      state_->slots.push_back(std::move(slot));
      state_->values.swap(pending.value);
      // Earlier cached pointers may refer to the old tree. Rebind only at arm.
      return PreparedStatus::ok;
    } catch (const std::bad_alloc &) {
      return PreparedStatus::allocation_failure;
    } catch (...) {
      return PreparedStatus::invalid_value;
    }
  }

  PreparedStatus arm(std::string_view name,
                     PreparedOpaqueWriter &writer) noexcept {
    if (!state_)
      return PreparedStatus::uninitialized;
    if (state_->outer != PreparedOuterOutcome::ready &&
        state_->outer != PreparedOuterOutcome::running)
      return PreparedStatus::invalid_state;
    if (writer.state_)
      return PreparedStatus::writer_in_use;
    const auto index = find(name);
    if (index == state_->slots.size())
      return PreparedStatus::invalid_value;
    auto &slot = state_->slots[index];
    if (slot.phase != PreparedSlotState::prepared)
      return PreparedStatus::invalid_state;
    // Everything below uses pre-existing nodes; no insertion or allocation.
    auto &wrapper = state_->values.at(slot.name);
    slot.encoded = &wrapper.at("data").get_ref<std::string &>();
    slot.used = wrapper.at("used_bytes").get_ptr<json::number_unsigned_t *>();
    state_->sealed = true;
    slot.phase = PreparedSlotState::armed;
    writer.state_ = state_;
    writer.index_ = index;
    writer.epoch_ = slot.epoch;
    return PreparedStatus::ok;
  }

  const json *extensions() const noexcept {
    return state_ ? &state_->values : nullptr;
  }
  PreparedSlotState slot_state(std::string_view name) const noexcept {
    if (!state_)
      return PreparedSlotState::missing;
    const auto index = find(name);
    return index == state_->slots.size() ? PreparedSlotState::missing
                                         : state_->slots[index].phase;
  }
  PreparedOuterOutcome outcome() const noexcept {
    return state_ ? state_->outer : PreparedOuterOutcome::ready;
  }

  PreparedStatus freeze(FrozenStatementExtensions &output) noexcept {
    if (!state_)
      return PreparedStatus::uninitialized;
    if (!state_->sealed || state_->exported || !output.empty() ||
        state_->outer == PreparedOuterOutcome::ready ||
        state_->outer == PreparedOuterOutcome::running)
      return PreparedStatus::invalid_state;
    // run() has revoked all writers. Alias the existing guarded control block;
    // neither a JSON copy nor another ownership allocation is needed.
    output.values_ = std::shared_ptr<const json>(state_, &state_->values);
    output.outcome_ = state_->outer;
    state_->exported = true;
    return PreparedStatus::ok;
  }

  // A local exception fence, not an integration with current run_script/HTTP.
  // Callback returns true for SQL success, false for SQL error. It must not
  // move or destroy its owning frame; all frame/writer access is serialized.
  template <class Executor> PreparedStatus run(Executor &&executor) noexcept {
    if (!state_)
      return PreparedStatus::uninitialized;
    if (!state_->sealed || state_->outer != PreparedOuterOutcome::ready)
      return PreparedStatus::invalid_state;
    state_->outer = PreparedOuterOutcome::running;
    try {
      state_->outer = std::forward<Executor>(executor)(*this)
                          ? PreparedOuterOutcome::success
                          : PreparedOuterOutcome::sql_error;
    } catch (...) {
      state_->outer = PreparedOuterOutcome::executor_exception;
    }
    revoke_all();
    return PreparedStatus::ok;
  }
};

static_assert(!std::is_copy_constructible_v<PreparedStatementFrame>);
static_assert(!std::is_move_assignable_v<PreparedStatementFrame>);
static_assert(!std::is_copy_constructible_v<PreparedOpaqueWriter>);
static_assert(!std::is_move_assignable_v<PreparedOpaqueWriter>);
static_assert(!std::is_copy_constructible_v<FrozenStatementExtensions>);
static_assert(!std::is_move_assignable_v<FrozenStatementExtensions>);
static_assert(std::is_nothrow_move_constructible_v<StatementExtensions>);
} // namespace xsql::experimental
