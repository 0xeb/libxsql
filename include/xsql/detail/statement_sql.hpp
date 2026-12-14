// Copyright (c) 2024-2026 Elias Bachaalany
// SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
#pragma once

#include <sqlite3.h>
#include <functional>
#include <string>
#include <utility>
#include <vector>

namespace xsql::detail {

inline std::size_t skip_prepared_sql_trivia(const std::string& sql, std::size_t pos = 0) {
    while (pos < sql.size()) {
        const char c = sql[pos];
        if (c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\f' || c == ';') ++pos;
        else if (sql.compare(pos, 3, "\xEF\xBB\xBF") == 0) pos += 3;
        else if (sql.compare(pos, 2, "--") == 0) {
            const auto end = sql.find('\n', pos + 2);
            pos = end == std::string::npos ? sql.size() : end + 1;
        } else if (sql.compare(pos, 2, "/*") == 0) {
            const auto end = sql.find("*/", pos + 2);
            pos = end == std::string::npos ? sql.size() : end + 2;
        } else break;
    }
    return pos;
}

inline bool prepared_sql_is_pragma(const std::string& sql) {
    std::size_t pos = 0;
    auto token = [&]() {
        pos = skip_prepared_sql_trivia(sql, pos);
        std::string word;
        while (pos < sql.size()) {
            const auto c = static_cast<unsigned char>(sql[pos]);
            if (!((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
                  (c >= '0' && c <= '9') || c == '_' || c == '$' || c >= 0x80)) break;
            word.push_back(c >= 'A' && c <= 'Z' ? static_cast<char>(c - 'A' + 'a') : static_cast<char>(c));
            ++pos;
        }
        return word;
    };
    auto word = token();
    if (word == "explain") {
        word = token();
        if (word == "query") {
            if (token() != "plan") return false;
            word = token();
        }
    }
    return word == "pragma";
}

// Never prepare SQL merely to split it: PRAGMAs can have prepare-time effects.
// Scan quotes/comments once; ask SQLite about an actual delimiter only (also
// handles trigger bodies). This avoids complete() rescanning every SQL prefix.
inline bool collect_safe_prepared_statement(const std::string& sql,
    std::vector<std::string>& statements, std::string& error,
    const std::function<bool()>* interrupted = nullptr) {
    auto fail = [&](const char* text) { error = text; return false; };
    statements.clear();
    error.clear();
    if (sql.find('\0') != std::string::npos) return fail("Prepared SQL cannot contain NUL bytes");
    if (prepared_sql_is_pragma(sql)) return fail("Prepared SQL does not support PRAGMA statements");
    const auto start = skip_prepared_sql_trivia(sql);
    if (start == sql.size()) return fail("Prepared SQL requires exactly one statement");
    auto id_char = [](unsigned char c) {
        return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
               (c >= '0' && c <= '9') || c == '_' || c == '$' || c >= 0x80;
    };
    auto space = [](char c) {
        return c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\f';
    };
    std::string completion_sql;
    completion_sql.reserve(sql.size() - start);
    for (std::size_t i = start; i < sql.size();) {
        if (interrupted && (*interrupted)()) return fail("Statement preflight interrupted");
        const auto begin = i;
        const char c = sql[i];
        bool parameter = false;
        if (c == '$' || c == ':' || c == '@' || c == '#') {
            parameter = true;
            ++i;
            std::size_t names = 0;
            while (i < sql.size()) {
                if (id_char(static_cast<unsigned char>(sql[i]))) { ++names; ++i; }
                else if (sql.compare(i, 2, "::") == 0) i += 2;
                else if (sql[i] == '(' && names > 0) {
                    ++i;
                    while (i < sql.size() && !space(sql[i]) && sql[i] != ')') ++i;
                    if (i == sql.size() || sql[i] != ')')
                        return fail("Invalid prepared SQL parameter token");
                    ++i;
                    break;
                } else break;
            }
            if (names == 0) return fail("Invalid prepared SQL parameter token");
        } else if (id_char(static_cast<unsigned char>(c))) {
            do { ++i; } while (i < sql.size() && id_char(static_cast<unsigned char>(sql[i])));
        } else if (c == '\'' || c == '"' || c == '`' || c == '[') {
            const char close = c == '[' ? ']' : c;
            ++i;
            while (i < sql.size()) {
                if (sql[i++] != close) continue;
                if (close != ']' && i < sql.size() && sql[i] == close) ++i;
                else break;
            }
        } else if (sql.compare(i, 2, "--") == 0) {
            const auto end = sql.find('\n', i + 2);
            i = end == std::string::npos ? sql.size() : end + 1;
        } else if (sql.compare(i, 2, "/*") == 0) {
            const auto end = sql.find("*/", i + 2);
            i = end == std::string::npos ? sql.size() : end + 2;
        } else ++i;
        // complete() has a simpler tokenizer than prepare(): a quote or
        // semicolon inside a Tcl parameter suffix must not affect its state.
        if (parameter) completion_sql.push_back('?');
        else completion_sql.append(sql, begin, i - begin);
        if (c == ';' && sqlite3_complete(completion_sql.c_str())) {
            if (skip_prepared_sql_trivia(sql, i) != sql.size())
                return fail("Prepared SQL requires exactly one statement");
            statements.push_back(sql.substr(start, i - start));
            return true;
        }
    }
    statements.push_back(sql.substr(start));
    return true;
}

} // namespace xsql::detail
