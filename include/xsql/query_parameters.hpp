// Copyright (c) 2024-2026 Elias Bachaalany
// SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
#pragma once
#include <xsql/database.hpp>
#include <xsql/json.hpp>
#include <charconv>
#include <cmath>
#include <stdexcept>
#include <string_view>
#if !(defined(__cpp_lib_to_chars) && __cpp_lib_to_chars >= 201611L)
#include <locale>
#include <sstream>
#endif

namespace xsql {
inline constexpr const char* bound_query_protocol = "xsql.bound-query.v1";

// Decode values into the prepared-query type, without evaluating SQL or
// including the supplied values in diagnostics.
inline std::vector<QueryParam> decode_query_parameters(const json& params) {
    if (!params.is_array()) throw std::invalid_argument("params must be an array");
    std::vector<QueryParam> out;
    out.reserve(params.size());
    for (const auto& p : params) {
        if (!p.is_object() || !p.contains("type") || !p["type"].is_string())
            throw std::invalid_argument("parameter requires a type");
        const auto type = p["type"].get<std::string>();
        if (type == "null") {
            if (p.size() != 1) throw std::invalid_argument("null parameter has extra fields");
            out.emplace_back(nullptr);
            continue;
        }
        const char* key = type == "blob" ? "base64" : "value";
        if (p.size() != 2 || !p.contains(key) || !p[key].is_string())
            throw std::invalid_argument("parameter requires exactly one string value");
        const auto value = p[key].get<std::string>();
        if (type == "text") out.emplace_back(value);
        else if (type == "int64") {
            int64_t number = 0;
            auto r = std::from_chars(value.data(), value.data() + value.size(), number);
            if (value.empty() || r.ec != std::errc{} || r.ptr != value.data() + value.size())
                throw std::invalid_argument("invalid int64 parameter");
            out.emplace_back(number);
        } else if (type == "float64") {
            double number = 0;
#if defined(__cpp_lib_to_chars) && __cpp_lib_to_chars >= 201611L
            auto r = std::from_chars(value.data(), value.data() + value.size(), number);
            if (value.empty() || r.ec != std::errc{} || r.ptr != value.data() + value.size() || !std::isfinite(number))
                throw std::invalid_argument("invalid float64 parameter");
#else
            auto valid_float64_syntax = [](std::string_view s, bool& nonzero_sig) -> bool {
                nonzero_sig = false;
                size_t i = 0;
                if (i < s.size() && s[i] == '-') ++i;
                size_t int_digits = 0;
                while (i < s.size() && s[i] >= '0' && s[i] <= '9') {
                    if (s[i] != '0') nonzero_sig = true;
                    ++int_digits;
                    ++i;
                }
                size_t frac_digits = 0;
                if (i < s.size() && s[i] == '.') {
                    ++i;
                    while (i < s.size() && s[i] >= '0' && s[i] <= '9') {
                        if (s[i] != '0') nonzero_sig = true;
                        ++frac_digits;
                        ++i;
                    }
                }
                if (int_digits == 0 && frac_digits == 0) return false;
                if (i < s.size() && (s[i] == 'e' || s[i] == 'E')) {
                    ++i;
                    if (i < s.size() && (s[i] == '+' || s[i] == '-')) ++i;
                    size_t exp_digits = 0;
                    while (i < s.size() && s[i] >= '0' && s[i] <= '9') {
                        ++exp_digits;
                        ++i;
                    }
                    if (exp_digits == 0) return false;
                }
                return i == s.size();
            };
            bool nonzero_sig = false;
            if (!valid_float64_syntax(value, nonzero_sig))
                throw std::invalid_argument("invalid float64 parameter");
            std::istringstream iss(value);
            iss.imbue(std::locale::classic());
            iss >> number;
            if (!iss || !iss.eof() || !std::isfinite(number) || (nonzero_sig && number == 0.0))
                throw std::invalid_argument("invalid float64 parameter");
#endif
            out.emplace_back(number);
        } else if (type == "blob") {
            static constexpr int8_t kBase64Val[256] = {
                -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
                -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
                -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,62,-1,-1,-1,63,
                52,53,54,55,56,57,58,59,60,61,-1,-1,-1,-1,-1,-1,
                -1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9,10,11,12,13,14,
                15,16,17,18,19,20,21,22,23,24,25,-1,-1,-1,-1,-1,
                -1,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,
                41,42,43,44,45,46,47,48,49,50,51,-1,-1,-1,-1,-1,
                -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
                -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
                -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
                -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
                -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
                -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
                -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
                -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
            };
            if (value.size() % 4) throw std::invalid_argument("invalid base64 parameter");
            std::vector<uint8_t> bytes;
            bytes.reserve((value.size() / 4) * 3);
            for (size_t i = 0; i < value.size(); i += 4) {
                unsigned word = 0, padding = 0;
                for (size_t j = 0; j < 4; ++j) {
                    const unsigned char c = static_cast<unsigned char>(value[i + j]);
                    if (c == '=') {
                        if (i + 4 != value.size() || j < 2) throw std::invalid_argument("invalid base64 parameter");
                        ++padding; word <<= 6;
                    } else {
                        const int8_t digit = kBase64Val[c];
                        if (padding || digit < 0) throw std::invalid_argument("invalid base64 parameter");
                        word = (word << 6) | static_cast<unsigned>(digit);
                    }
                }
                if (padding > 2 || (padding == 2 && (word & 0xffff)) || (padding == 1 && (word & 0xff)))
                    throw std::invalid_argument("invalid base64 parameter");
                bytes.push_back(static_cast<uint8_t>(word >> 16));
                if (padding < 2) bytes.push_back(static_cast<uint8_t>(word >> 8));
                if (!padding) bytes.push_back(static_cast<uint8_t>(word));
            }
            out.emplace_back(std::move(bytes));
        } else throw std::invalid_argument("unsupported parameter type");
    }
    return out;
}
} // namespace xsql
