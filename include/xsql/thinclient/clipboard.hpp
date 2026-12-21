// Copyright (c) 2024-2026 Elias Bachaalany
// SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
//
// This file is licensed under the Human-Origin Source License v1.0.
// See LICENSE.

#pragma once

/**
 * @file clipboard.hpp
 * @brief Put text on the system clipboard (Windows), with a test override.
 *
 * What to copy is each tool's business; this header only performs the copy.
 */

#include <cstring>
#include <functional>
#include <string>
#include <utility>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#endif

namespace xsql::thinclient {

using clipboard_copy_fn_t = std::function<bool(const std::string&)>;

inline clipboard_copy_fn_t& clipboard_copy_override() {
    static clipboard_copy_fn_t fn;
    return fn;
}

inline void set_clipboard_copy_override_for_tests(clipboard_copy_fn_t fn) {
    clipboard_copy_override() = std::move(fn);
}

inline bool try_copy_text_to_clipboard_windows_impl(const std::string& text) {
#ifdef _WIN32
    if (text.empty()) {
        return false;
    }

    int wide_len = MultiByteToWideChar(CP_UTF8, 0, text.c_str(), -1, nullptr, 0);
    if (wide_len <= 0) {
        return false;
    }

    std::wstring wide(static_cast<size_t>(wide_len), L'\0');
    if (MultiByteToWideChar(CP_UTF8, 0, text.c_str(), -1, wide.data(), wide_len) <= 0) {
        return false;
    }

    if (!OpenClipboard(nullptr)) {
        return false;
    }

    struct close_guard_t {
        ~close_guard_t() { CloseClipboard(); }
    } close_guard;

    if (!EmptyClipboard()) {
        return false;
    }

    const size_t bytes = static_cast<size_t>(wide_len) * sizeof(wchar_t);
    HGLOBAL handle = GlobalAlloc(GMEM_MOVEABLE, bytes);
    if (handle == nullptr) {
        return false;
    }

    void* mem = GlobalLock(handle);
    if (mem == nullptr) {
        GlobalFree(handle);
        return false;
    }

    memcpy(mem, wide.c_str(), bytes);
    GlobalUnlock(handle);

    if (SetClipboardData(CF_UNICODETEXT, handle) == nullptr) {
        GlobalFree(handle);
        return false;
    }

    return true;
#else
    (void)text;
    return false;
#endif
}

inline bool try_copy_text_to_clipboard_windows(const std::string& text) {
    auto& override_fn = clipboard_copy_override();
    if (override_fn) {
        return override_fn(text);
    }
    return try_copy_text_to_clipboard_windows_impl(text);
}

}  // namespace xsql::thinclient
