// Copyright (c) 2024-2026 Elias Bachaalany
// SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
#pragma once

#include <array>
#include <limits>
#include <optional>
#include <type_traits>
#include <xsql/query_parameters.hpp>
#if !(defined(__cpp_lib_to_chars) && __cpp_lib_to_chars >= 201611L)
#include <iomanip>
#include <locale>
#include <sstream>
#endif

namespace xsql {
namespace bound_request_detail {
inline bool utf8(std::string_view text) noexcept {
  for (std::size_t i = 0; i < text.size();) {
    const auto first = static_cast<unsigned char>(text[i++]);
    if (first < 0x80)
      continue;
    unsigned remaining = 0;
    std::uint32_t value = 0, minimum = 0;
    if (first >= 0xc2 && first <= 0xdf) {
      remaining = 1;
      value = first & 0x1f;
      minimum = 0x80;
    } else if (first >= 0xe0 && first <= 0xef) {
      remaining = 2;
      value = first & 0x0f;
      minimum = 0x800;
    } else if (first >= 0xf0 && first <= 0xf4) {
      remaining = 3;
      value = first & 0x07;
      minimum = 0x10000;
    } else
      return false;
    if (remaining > text.size() - i)
      return false;
    while (remaining--) {
      const auto c = static_cast<unsigned char>(text[i++]);
      if ((c & 0xc0) != 0x80)
        return false;
      value = (value << 6) | (c & 0x3f);
    }
    if (value < minimum || value > 0x10ffff ||
        (value >= 0xd800 && value <= 0xdfff))
      return false;
  }
  return true;
}
inline void require_utf8(std::string_view text) {
  if (!utf8(text))
    throw std::invalid_argument("bound request requires valid UTF-8");
}
inline std::string decimal(int64_t value) {
  std::array<char, 32> buffer{};
  const auto result =
      std::to_chars(buffer.data(), buffer.data() + buffer.size(), value);
  if (result.ec != std::errc{})
    throw std::runtime_error("int64 encoding failed");
  return {buffer.data(), result.ptr};
}
inline std::string decimal(double value) {
  if (!std::isfinite(value))
    throw std::invalid_argument("float64 parameter must be finite");
  if (value == 0)
    return std::signbit(value) ? "-0" : "0";
#if defined(__cpp_lib_to_chars) && __cpp_lib_to_chars >= 201611L
  std::array<char, 128> buffer{};
  const auto result = std::to_chars(
      buffer.data(), buffer.data() + buffer.size(), value,
      std::chars_format::general, std::numeric_limits<double>::max_digits10);
  if (result.ec != std::errc{})
    throw std::runtime_error("float64 encoding failed");
  return {buffer.data(), result.ptr};
#else
  std::ostringstream oss;
  oss.imbue(std::locale::classic());
  oss << std::setprecision(std::numeric_limits<double>::max_digits10) << value;
  return oss.str();
#endif
}
inline std::string base64(const std::vector<uint8_t> &bytes) {
  const auto groups = bytes.size() / 3 + (bytes.size() % 3 != 0);
  if (groups > std::string{}.max_size() / 4)
    throw std::invalid_argument("blob parameter exceeds encoded size limit");
  std::string encoded(groups * 4, '=');
  constexpr char alphabet[] =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  std::size_t dst = 0;
  for (std::size_t src = 0; src < bytes.size(); src += 3) {
    const auto remaining = bytes.size() - src;
    const unsigned a = bytes[src], b = remaining > 1 ? bytes[src + 1] : 0;
    const unsigned c = remaining > 2 ? bytes[src + 2] : 0;
    encoded[dst++] = alphabet[a >> 2];
    encoded[dst++] = alphabet[((a & 3) << 4) | (b >> 4)];
    encoded[dst++] = remaining > 1 ? alphabet[((b & 15) << 2) | (c >> 6)] : '=';
    encoded[dst++] = remaining > 2 ? alphabet[c & 63] : '=';
  }
  return encoded;
}
} // namespace bound_request_detail

// Pure, fallible JSON encoding; no SQL/transport admission or no-allocation
// guarantee.
inline json encode_query_parameters(const std::vector<QueryParam> &params) {
  auto result = json::array();
  result.get_ref<json::array_t &>().reserve(params.size());
  for (const auto &parameter : params) {
    if (parameter.valueless_by_exception())
      throw std::invalid_argument("parameter has no value");
    result.push_back(std::visit(
        [](const auto &value) -> json {
          using T = std::decay_t<decltype(value)>;
          if constexpr (std::is_same_v<T, std::nullptr_t>) {
            return json{{"type", "null"}};
          } else if constexpr (std::is_same_v<T, int64_t>) {
            return json{{"type", "int64"},
                        {"value", bound_request_detail::decimal(value)}};
          } else if constexpr (std::is_same_v<T, double>) {
            return json{{"type", "float64"},
                        {"value", bound_request_detail::decimal(value)}};
          } else if constexpr (std::is_same_v<T, std::string>) {
            bound_request_detail::require_utf8(value);
            return json{{"type", "text"}, {"value", value}};
          } else {
            return json{{"type", "blob"},
                        {"base64", bound_request_detail::base64(value)}};
          }
        },
        parameter));
  }
  return result;
}

struct BoundQueryRequestOptions {
  std::optional<std::string> expected_source;
  std::optional<bool> include_sql;
};

// An explicit empty params vector still selects the bound protocol. SQL is
// preserved, not parsed/admitted; server capability/context checks still apply.
inline json
make_bound_query_request(const std::string &sql,
                         const std::vector<QueryParam> &params,
                         const BoundQueryRequestOptions &options = {}) {
  bound_request_detail::require_utf8(sql);
  if (options.expected_source.has_value()) {
    if (options.expected_source->empty())
      throw std::invalid_argument("expected source must be nonempty");
    bound_request_detail::require_utf8(*options.expected_source);
  }
  auto result = json{{"protocol", bound_query_protocol},
                     {"sql", sql},
                     {"params", encode_query_parameters(params)}};
  if (options.expected_source.has_value())
    result["expected_source"] = *options.expected_source;
  if (options.include_sql.has_value())
    result["include_sql"] = *options.include_sql;
  return result;
}
} // namespace xsql
