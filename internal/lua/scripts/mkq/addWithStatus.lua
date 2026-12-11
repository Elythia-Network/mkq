--[[
  mkq extension, not part of BullMQ: wraps one of BullMQ's add scripts
  (addStandardJob-9, addDelayedJob-6, addPrioritizedJob-9) and reports
  what that script did, in the same atomic call.

  The Go preprocessor replaces the "@mkq-body" line below with the
  preprocessed BullMQ script, so the script runs unchanged as the body
  of a local function: its top-level `return` becomes the function's
  return value. The wrapper itself only reads (EXISTS / GET); what is
  written to Redis is exactly what the BullMQ script writes.

    Input: the KEYS and ARGV of the wrapped script.
      ARGV[1] msgpacked arguments array
            [1] key prefix
            [2] custom id ("" when Redis generates one)
            [9] deduplication key (nil without deduplication)

    Output: {kind, result, dedupMatched}
      kind          "created" | "existing" | "deduplicated" | "error"
      result        what the BullMQ script returned: the job id, or a
                    negative error code (kind "error")
      dedupMatched  1 when the deduplication key held the returned id
                    before the call, else 0
]]
local mkqArgs = cmsgpack.unpack(ARGV[1])
local mkqPrefix = mkqArgs[1]
local mkqCustomId = mkqArgs[2]
local mkqDedupKey = mkqArgs[9]

-- 本体より先に読む。本体が書いた後では、元からあったのか今作ったのかが
-- 分からない。
local mkqExisted = false
if type(mkqCustomId) == "string" and mkqCustomId ~= "" then
  mkqExisted = redis.call("EXISTS", mkqPrefix .. mkqCustomId) == 1
end
local mkqDedupId = false
local mkqDedupJobExisted = false
if type(mkqDedupKey) == "string" then
  mkqDedupId = redis.call("GET", mkqDedupKey)
  if mkqDedupId then
    mkqDedupJobExisted = redis.call("EXISTS", mkqPrefix .. mkqDedupId) == 1
  end
end

local function mkqAdd()
--- @mkq-body
end

local mkqRes = mkqAdd()
if type(mkqRes) ~= "string" then
  return {"error", mkqRes, 0}
end

local mkqMatched = 0
if mkqDedupId and mkqDedupId == mkqRes then
  mkqMatched = 1
end

-- 同じ ID の Job が先にあれば、BullMQ の本体は handleDuplicatedJob で何も
-- 積まずにその ID を返す。重複除去より先に判定される (本体と同じ順)。
-- 返った ID も確かめ、本体が別の ID を返す形に変わっても existing と
-- 取り違えないようにする。
if mkqExisted and mkqRes == mkqCustomId then
  return {"existing", mkqRes, mkqMatched}
end

-- 重複除去のキーが指していた ID が返ったら当たり。ただし、そのキーが
-- 指す Job が消えていて (古いキー)、同じ ID を WithJobID で指定した
-- 今回の呼び出しが Job を作り直した場合は、作った側に数える。
if mkqMatched == 1 and (mkqDedupJobExisted or redis.call("EXISTS", mkqPrefix .. mkqRes) == 0) then
  return {"deduplicated", mkqRes, mkqMatched}
end

return {"created", mkqRes, mkqMatched}
