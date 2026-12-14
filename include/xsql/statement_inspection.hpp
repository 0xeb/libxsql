// Copyright (c) 2024-2026 Elias Bachaalany
// SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
#pragma once

#include <cstddef>
#include <functional>
#include <optional>
#include <string>
#include <vector>

namespace xsql {

enum class StatementAccessKind { read, insert, update, delete_, function, schema, control, unknown };

struct StatementAccess {
    StatementAccessKind kind = StatementAccessKind::unknown;
    int sqlite_action = 0;
    std::string schema;
    std::string object;
    std::string column;
    std::string argument;
    std::string origin;  // Innermost view/trigger, when SQLite supplies it.
};

struct StatementTablePermission {
    std::string schema = "main";
    std::string table;
    bool read = true;
    bool insert = false;
    bool update = false;
    bool delete_ = false;
};

struct StatementAccessPolicy {
    std::vector<StatementTablePermission> tables;
    // Names resolve against this connection. The caller owns function
    // registration; a name does not establish immutable builtin identity.
    std::vector<std::string> functions;
};

struct StatementInspectionOptions {
    // Absent: describe access. Present: reject unlisted table/function access
    // and all schema/control/unknown actions, in addition to normal write gates.
    std::optional<StatementAccessPolicy> policy;
    std::size_t max_sql_bytes = 65536;
    std::size_t max_events = 256;
    std::size_t max_text_bytes = 65536;
    int timeout_ms = 1000;  // Cooperative; 0 disables this inspection's deadline.
    std::function<bool()> should_cancel;
};

struct StatementInspection {
    // Only a complete successful prepare is a proof. Partial traces on denial,
    // errors, interruption or exhausted bounds must never authorize execution.
    bool complete = false;
    bool readonly = false;  // SQLite write flag, not a function-purity guarantee.
    std::vector<StatementAccess> accesses;
    std::string error;
};

} // namespace xsql
