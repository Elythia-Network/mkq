--[[
  mkq extension, not vendored from BullMQ: get the status of one job.

  When the job HASH exists, looks the job up in the same order as BullMQ's
  getStateV2-8.lua. When it does not, reports 'dangling' if the ID is still
  in one of the sets or the active list, and 'missing' otherwise.

  Input:
    KEYS[1] 'completed' key
    KEYS[2] 'failed' key
    KEYS[3] 'delayed' key
    KEYS[4] 'active' key
    KEYS[5] 'wait' key
    KEYS[6] 'paused' key
    KEYS[7] 'waiting-children' key
    KEYS[8] 'prioritized' key
    KEYS[9] job HASH key

    ARGV[1] job id
  Output:
    'missing'
    'dangling'
    'completed'
    'failed'
    'delayed'
    'prioritized'
    'active'
    'waiting'
    'waiting-children'
    'unknown'
]]
local rcall = redis.call
local jobId = ARGV[1]

-- **EXISTS ではなく TYPE で見る。** ジョブ ID がキューの別のキー (wait、
-- id、events、<id>:logs、<id>:lock など) と同じ名前になると、EXISTS は 1 を
-- 返し、HASH が無いのに unknown と答えてしまう。TYPE ならコマンドの数は
-- 変わらない。別の HASH と重なるもの (meta、mkq のスケジュールの
-- repeat:<schedule id>、BullMQ の flow の <id>:processed や <id>:failed など) は、これでも
-- 見分けられない。
if rcall("TYPE", KEYS[9])["ok"] ~= "hash" then
  -- HASH だけが消え、ID がキューに残った不整合 (部分的なデータの喪失) を
  -- dangling として見分ける。見るのは O(1) の ZSET と、並行数ぶんしか
  -- 入らない active だけ。wait / paused は O(N) の LPOS になるので見ない。
  -- 一番多い照会は保持期間で消えたジョブのような存在しない ID で、そこで
  -- 長いリストを走査させない。
  if rcall("ZSCORE", KEYS[1], jobId) or rcall("ZSCORE", KEYS[2], jobId)
    or rcall("ZSCORE", KEYS[3], jobId) or rcall("ZSCORE", KEYS[8], jobId)
    or rcall("ZSCORE", KEYS[7], jobId) or rcall("LPOS", KEYS[4], jobId) then
    return "dangling"
  end
  return "missing"
end

-- ここから下は getStateV2-8.lua と同じ順。ZSET を先に O(1) で引き、
-- リストは LPOS で探す (LRANGE で全体を読まない)。
if rcall("ZSCORE", KEYS[1], jobId) then
  return "completed"
end

if rcall("ZSCORE", KEYS[2], jobId) then
  return "failed"
end

if rcall("ZSCORE", KEYS[3], jobId) then
  return "delayed"
end

if rcall("ZSCORE", KEYS[8], jobId) then
  return "prioritized"
end

if rcall("LPOS", KEYS[4], jobId) then
  return "active"
end

if rcall("LPOS", KEYS[5], jobId) then
  return "waiting"
end

-- BullMQ 5 が pause したまま残した paused リスト。BullMQ の getState と同じく
-- waiting と答える (BullMQ 6 には paused という状態は無い)。
if rcall("LPOS", KEYS[6], jobId) then
  return "waiting"
end

if rcall("ZSCORE", KEYS[7], jobId) then
  return "waiting-children"
end

return "unknown"
