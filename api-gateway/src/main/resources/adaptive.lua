-- Adaptive rate controller using AIMD (Additive Increase Multiplicative Decrease).
-- ARGV: [1]=latency_ms, [2]=error(0/1), [3]=max_rate, [4]=latency_threshold_ms,
--       [5]=error_rate_threshold_pct, [6]=min_samples, [7]=decrease_factor_pct,
--       [8]=increase_step, [9]=increase_consecutive, [10]=cooldown_sec,
--       [11]=eval_interval_sec, [12]=min_rate, [13]=max_rate_configured

local key = KEYS[1]
local now = tonumber(redis.call('TIME')[1])
local width = tonumber(ARGV[11])
local interval = math.floor(now / width)
local maxRate = math.min(tonumber(ARGV[3]), tonumber(ARGV[13]))
local minRate = math.min(maxRate, tonumber(ARGV[12]))

local h = redis.call('HMGET', key, 'interval', 'total', 'slow', 'fast', 'errors', 'rate', 'healthy', 'lastChange')
local rate = math.min(maxRate, math.max(minRate, tonumber(h[6]) or maxRate))
local healthy = tonumber(h[7]) or 0
local lastChange = tonumber(h[8]) or 0

if tonumber(h[1]) ~= interval then
    local n = tonumber(h[2]) or 0

    -- Only evaluate if we have enough samples and cooldown has passed
    if tonumber(h[1]) == interval - 1 and n >= tonumber(ARGV[6]) and (now - lastChange) >= tonumber(ARGV[10]) then
        local slowRatio = tonumber(h[3]) / n
        local errorRatio = tonumber(h[5]) / n
        local fastRatio = tonumber(h[4]) / n
        local errorThreshold = tonumber(ARGV[5]) / 100.0

        -- Decrease: high latency or high error rate
        if slowRatio > 0.05 or errorRatio > errorThreshold then
            local decreaseFactor = tonumber(ARGV[7]) / 100.0
            rate = math.max(minRate, math.floor(rate * decreaseFactor))
            healthy = 0
            lastChange = now
        -- Increase: low latency AND low error rate for consecutive intervals
        elseif fastRatio >= 0.95 and errorRatio < (errorThreshold * 0.25) and n >= rate * width * 0.8 then
            healthy = healthy + 1
            if healthy >= tonumber(ARGV[9]) then
                rate = math.min(maxRate, rate + tonumber(ARGV[8]))
                healthy = 0
                lastChange = now
            end
        else
            healthy = 0
        end
    else
        healthy = 0
    end
    redis.call('HSET', key, 'interval', interval, 'total', 0, 'slow', 0, 'fast', 0, 'errors', 0, 'rate', rate, 'healthy', healthy, 'lastChange', lastChange)
end

redis.call('HINCRBY', key, 'total', 1)
if tonumber(ARGV[1]) > tonumber(ARGV[4]) then redis.call('HINCRBY', key, 'slow', 1) end
if tonumber(ARGV[1]) < (tonumber(ARGV[4]) * 0.6) then redis.call('HINCRBY', key, 'fast', 1) end
redis.call('HINCRBY', key, 'errors', ARGV[2])
redis.call('EXPIRE', key, math.max(120, 3 * width + tonumber(ARGV[10])))
return rate