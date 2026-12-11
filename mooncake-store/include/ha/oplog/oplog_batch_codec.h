#pragma once

#include <string>
#include <string_view>

#include "ha/oplog/oplog_batch_types.h"

namespace mooncake {

enum class OpLogBatchEncoding { Json, Binary, BinaryZstd };

bool ParseOpLogBatchEncoding(std::string_view value,
                             OpLogBatchEncoding* encoding);

std::string EncodeDurablePrefix(const DurablePrefix& prefix);
bool DecodeDurablePrefix(const std::string& value, DurablePrefix* prefix,
                         std::string* reason = nullptr);

std::string EncodeOpLogBatchRecord(const OpLogBatchRecord& batch);
bool EncodeOpLogBatchRecord(const OpLogBatchRecord& batch,
                            OpLogBatchEncoding encoding, std::string* output,
                            std::string* reason = nullptr);
bool DecodeOpLogBatchRecord(const std::string& value, OpLogBatchRecord* batch,
                            std::string* reason = nullptr);

}  // namespace mooncake
