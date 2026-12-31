// Copyright (c) 2026 Philipp Orlov
// SPDX-License-Identifier: Apache-2.0

// Queue record integers are little-endian; message bodies remain opaque.
#pragma once

#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

#include "nosql/error.hpp"
#include "nosql/slice.hpp"
#include "nosql/internal/endian.hpp"

namespace nosql::internal {

inline constexpr std::uint8_t kMqExternalBody = 1u << 0;

/// enqueuedAt | expiresAt | deliveryCount | bodyLen | cidLen | flags | pad
inline constexpr std::size_t kMqRecordHdr = 28;
/// Byte offset of deliveryCount inside a message record.
inline constexpr std::size_t kMqDeliveryCountAt = 16;
/// leaseExpiresAt | consumerToken, then the message record verbatim -- keeping
/// it verbatim is what makes nack and lease expiry a move rather than a
/// re-encode, and what makes a crash mid-lease lose nothing.
inline constexpr std::size_t kMqLeaseHdr = 16;
/// reason | pad | deadAt, then the message record verbatim.
inline constexpr std::size_t kMqDeadHdr = 16;

struct MqRecord
{
    std::uint64_t enqueuedAtNanos = 0;
    std::uint64_t expiresAtNanos = 0;  ///< 0 = never
    std::uint32_t deliveryCount = 0;
    std::uint8_t flags = 0;
    std::string_view correlationId;
    Slice body;  ///< the blob key when kMqExternalBody is set
};

template <class T>
void mqAppend(std::string& out, T v)
{
    static_assert(std::is_trivially_copyable_v<T>);
    const Little<T> encoded(v);
    out.append(reinterpret_cast<const char*>(&encoded), sizeof encoded);
}

template <class T>
T mqRead(const std::byte* p)
{
    return readLittle<T>(p);
}

inline std::size_t mqEncodeSize(const MqRecord& r)
{
    if (r.correlationId.size() > 0xffff)
        throw Error(ErrorCode::InvalidArgument, "correlation id exceeds 65535 bytes");
    if (r.body.size() > 0xffffffffull)
        throw Error(ErrorCode::ValueTooLarge, "message body exceeds 4 GiB");
    return kMqRecordHdr + r.correlationId.size() + r.body.size();
}

inline void mqEncodeInto(std::byte* dst, const MqRecord& r) noexcept
{
    writeLittle<std::uint64_t>(dst, r.enqueuedAtNanos);
    writeLittle<std::uint64_t>(dst + 8, r.expiresAtNanos);
    writeLittle<std::uint32_t>(dst + 16, r.deliveryCount);
    writeLittle<std::uint32_t>(dst + 20, std::uint32_t(r.body.size()));
    writeLittle<std::uint16_t>(dst + 24, std::uint16_t(r.correlationId.size()));
    dst[26] = std::byte(r.flags);
    dst[27] = std::byte(0);
    std::byte* at = dst + kMqRecordHdr;
    if (!r.correlationId.empty()) {
        std::memcpy(at, r.correlationId.data(), r.correlationId.size());
        at += r.correlationId.size();
    }
    if (!r.body.empty())
        std::memcpy(at, r.body.data(), r.body.size());
}

inline std::string mqEncode(const MqRecord& r)
{
    const std::size_t size = mqEncodeSize(r);
    std::string out(size, '\0');
    mqEncodeInto(reinterpret_cast<std::byte*>(out.data()), r);
    return out;
}

/// Views point into `s`; nothing is copied.
inline MqRecord mqDecode(Slice s)
{
    if (s.size() < kMqRecordHdr)
        throw Error(ErrorCode::Corrupted, "message record shorter than its header");
    const std::byte* p = s.data();
    MqRecord r;
    r.enqueuedAtNanos = mqRead<std::uint64_t>(p);
    r.expiresAtNanos = mqRead<std::uint64_t>(p + 8);
    r.deliveryCount = mqRead<std::uint32_t>(p + kMqDeliveryCountAt);
    const auto bodyLen = mqRead<std::uint32_t>(p + 20);
    const auto cidLen = mqRead<std::uint16_t>(p + 24);
    r.flags = mqRead<std::uint8_t>(p + 26);
    if (kMqRecordHdr + cidLen + std::uint64_t(bodyLen) != s.size())
        throw Error(ErrorCode::Corrupted, "message record length mismatch");
    r.correlationId = std::string_view(s.chars() + kMqRecordHdr, cidLen);
    r.body = Slice(p + kMqRecordHdr + cidLen, bodyLen);
    return r;
}

/// Rewrites the delivery count of an encoded record in place; `record` points
/// at the first byte of a record of at least kMqRecordHdr bytes.
inline void mqSetDeliveryCount(void* record, std::uint32_t count) noexcept
{
    writeLittle<std::uint32_t>(static_cast<std::byte*>(record) + kMqDeliveryCountAt, count);
}

/// Writes the kMqLeaseHdr bytes of a lease header at `out`; the record follows
/// them verbatim. The same layout mqWrapLease builds.
inline void mqSetLeaseHeader(void* out, std::uint64_t expiresAtNanos, std::uint64_t token) noexcept
{
    writeLittle<std::uint64_t>(out, expiresAtNanos);
    writeLittle<std::uint64_t>(static_cast<std::byte*>(out) + 8, token);
}

inline std::string mqWrapLease(std::uint64_t expiresAtNanos, std::uint64_t token, Slice record)
{
    std::string out;
    out.reserve(kMqLeaseHdr + record.size());
    mqAppend(out, expiresAtNanos);
    mqAppend(out, token);
    out.append(record.chars(), record.size());
    return out;
}

inline void mqWrapDeadInto(std::byte* dst, std::uint8_t reason, std::uint64_t atNanos,
                           Slice record) noexcept
{
    dst[0] = std::byte(reason);
    std::memset(dst + 1, 0, 7);
    writeLittle<std::uint64_t>(dst + 8, atNanos);
    if (!record.empty())
        std::memcpy(dst + kMqDeadHdr, record.data(), record.size());
}

inline std::string mqWrapDead(std::uint8_t reason, std::uint64_t atNanos, Slice record)
{
    std::string out(kMqDeadHdr + record.size(), '\0');
    mqWrapDeadInto(reinterpret_cast<std::byte*>(out.data()), reason, atNanos, record);
    return out;
}

inline Slice mqUnwrap(Slice wrapped, std::size_t hdr)
{
    if (wrapped.size() < hdr)
        throw Error(ErrorCode::Corrupted, "wrapped message record is truncated");
    return wrapped.subspan(hdr);
}

/// The two fields of a lease header; `lease` must already have passed mqUnwrap.
inline std::uint64_t mqLeaseDeadline(Slice lease)
{
    return mqRead<std::uint64_t>(lease.data());
}
inline std::uint64_t mqLeaseToken(Slice lease)
{
    return mqRead<std::uint64_t>(lease.data() + 8);
}

/// Sequence numbers are the keys of every queue tree.
inline Little<std::uint64_t> mqSeqKey(std::uint64_t sequence) noexcept
{
    return Little<std::uint64_t>(sequence);
}

}  // namespace nosql::internal
