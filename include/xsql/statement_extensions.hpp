// Copyright (c) 2024-2026 Elias Bachaalany
// SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
#pragma once
#include <cmath>
#include <cstddef>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <xsql/json.hpp>
namespace xsql {
class StatementExtensions;
namespace experimental {
enum class PreparedStatus;
class FrozenStatementExtensions;
PreparedStatus adopt_frozen_extensions(StatementExtensions &destination,
                                      FrozenStatementExtensions &&source) noexcept;
} // namespace experimental
// Opaque provider-owned metadata, owned by one buffered statement response.
// Validated storage prevents a serializer from discovering oversized/invalid
// metadata after a provider has already acknowledged an external effect.
class StatementExtensions {
  friend experimental::PreparedStatus experimental::adopt_frozen_extensions(
      StatementExtensions &, experimental::FrozenStatementExtensions &&) noexcept;
  json values_ = json::object();
  std::shared_ptr<const json> frozen_;
  static bool name_valid(const std::string &name) {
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
    if (version == std::string::npos || version + 2 >= name.size() ||
        name[version + 2] < '1' || name[version + 2] > '9')
      return false;
    for (std::size_t i = version + 3; i < name.size(); ++i)
      if (name[i] < '0' || name[i] > '9')
        return false;
    return true;
  }
  static bool bounded(const json &value, std::size_t depth, std::size_t &nodes,
                      std::size_t &bytes) {
    if (depth > 16 || ++nodes > 4096 || value.is_binary() ||
        value.is_discarded())
      return false;
    if (value.is_number_float() && !std::isfinite(value.get<double>()))
      return false;
    auto charge = [&](std::size_t count) {
      if (count > max_bytes - bytes)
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

public:
  StatementExtensions() = default;
  StatementExtensions(const StatementExtensions &) = default;
  // A frozen result cannot be overwritten by an ordinary error/catch path.
  // Diagnostic construction is fallible; rejection precedes any mutation.
  StatementExtensions &operator=(const StatementExtensions &other) {
    if (this != &other) {
      if (frozen_)
        throw std::logic_error("frozen statement extensions cannot be replaced");
      values_ = other.values_;
      frozen_ = other.frozen_;
    }
    return *this;
  }
  // Direct member moves avoid default-constructing an allocating JSON object.
  StatementExtensions(StatementExtensions &&) noexcept = default;
  StatementExtensions &operator=(StatementExtensions &&other) {
    if (this != &other) {
      if (frozen_)
        throw std::logic_error("frozen statement extensions cannot be replaced");
      values_ = std::move(other.values_);
      frozen_ = std::move(other.frozen_);
    }
    return *this;
  }
  static constexpr std::size_t max_bytes = 65536;
  bool empty() const { return value().empty(); }
  const json &value() const { return frozen_ ? *frozen_ : values_; }
  bool set(const std::string &name, const json &value,
           std::string *error = nullptr) {
    auto fail = [&](const char *why) {
      if (error)
        *error = why;
      return false;
    };
    if (frozen_)
      return fail("frozen statement extensions cannot be changed");
    if (!name_valid(name) || !value.is_object())
      return fail("statement extensions require a versioned namespace and "
                  "object value");
    if (!values_.contains(name) && values_.size() >= 16)
      return fail("statement extensions exceed namespace limit");
    std::size_t nodes = 0, bytes = 0;
    if (!bounded(value, 2, nodes, bytes))
      return fail("statement extensions exceed depth/node limits or contain "
                  "non-JSON values");
    try {
      auto candidate = values_;
      candidate[name] = value;
      nodes = 0;
      bytes = 0;
      if (!bounded(candidate, 1, nodes, bytes) ||
          candidate.dump().size() > max_bytes)
        return fail("statement extensions exceed size/complexity limit");
      values_ = std::move(candidate);
    } catch (const json::exception &) {
      return fail("statement extensions contain invalid JSON text");
    }
    if (error)
      error->clear();
    return true;
  }
};
} // namespace xsql
