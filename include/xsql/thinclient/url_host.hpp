// Copyright (c) 2024-2026 Elias Bachaalany
// SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
//
// This file is licensed under the Human-Origin Source License v1.0.
// See LICENSE.

#pragma once

/**
 * @file url_host.hpp
 * @brief Render a bind address as the host part of an http:// URL.
 *
 * Shared by the HTTP server, the client, and every tool's banners and
 * connection text.
 */

#include <string>

namespace xsql::thinclient {

/** An empty host means the loopback default, 127.0.0.1. */
inline std::string normalize_url_host(const std::string& host) {
    if (host.empty()) {
        return "127.0.0.1";
    }
    return host;
}

/** The host as it appears in a URL: an IPv6 literal gets brackets. */
inline std::string format_url_host(const std::string& host) {
    std::string normalized = normalize_url_host(host);
    if (!normalized.empty() &&
        normalized.front() != '[' &&
        normalized.find(':') != std::string::npos) {
        normalized = "[" + normalized + "]";
    }
    return normalized;
}

/**
 * Host a client should dial to reach a server bound to `bind_host`, rendered
 * for a URL. A wildcard bind (0.0.0.0, ::) accepts connections but is not a
 * dialable address (curl on Windows refuses both), so it is advertised as the
 * matching loopback; every other host goes through format_url_host().
 */
inline std::string format_connect_url_host(const std::string& bind_host) {
    const std::string host = normalize_url_host(bind_host);
    if (host == "0.0.0.0") {
        return "127.0.0.1";
    }
    if (host == "::" || host == "[::]") {
        return "[::1]";
    }
    return format_url_host(host);
}

}  // namespace xsql::thinclient
