// Copyright (c) 2026 Philipp Orlov
// SPDX-License-Identifier: Apache-2.0

#pragma once

// Little-endian storage and unaligned load/store helpers live in libcore's libbase.
#include "base/endian.hpp"

namespace nosql::internal {

using base::kLittleEndian;
using base::Little;
using base::readLittle;
using base::writeLittle;

}  // namespace nosql::internal
