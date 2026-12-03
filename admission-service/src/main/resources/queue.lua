-- All sale keys share a Redis Cluster hash tag. Tickets expire after a fixed lifetime.
local queue, sequence, owners, expiries, quota = unpack(KEYS)
local op, subject, ticket, token = unpack(ARGV)
local capacity, perSecond = tonumber(ARGV[5]), tonumber(ARGV[6])
local prefix = ARGV[7]
local time = redis.call('TIME')
local now = tonumber(time[1])*1000 + math.floor(tonumber(time[2])/1000)
local ttl = 300
local expired = redis.call('ZRANGEBYSCORE', expiries, '-inf', now)
for _, id in ipairs(expired) do
    redis.call('ZREM', queue, id)
    redis.call('ZREM', expiries, id)
    redis.call('HDEL', owners, id)
end
local userKey = prefix .. 'user:' .. subject
local previous = redis.call('GET', userKey)
if op == 'join' then
    if previous then return {'WAITING',previous} end
    if redis.call('ZCARD',queue) >= capacity then return {'FULL'} end
    redis.call('ZADD',queue,redis.call('INCR',sequence),ticket)
    redis.call('ZADD',expiries,now+ttl*1000,ticket)
    redis.call('HSET',owners,ticket,subject)
    redis.call('SET',userKey,ticket,'EX',ttl)
    for _,key in ipairs({queue,sequence,owners,expiries}) do redis.call('EXPIRE',key,ttl+1) end
    return {'WAITING',ticket}
end
if previous ~= ticket then return {'MISSING'} end
local admitted = redis.call('GET',prefix .. 'admitted:' .. ticket)
if admitted then return {'ADMITTED',admitted} end
local rank = redis.call('ZRANK',queue,ticket)
if not rank then return {'MISSING'} end
if rank > 0 or tonumber(redis.call('GET',quota) or 0) >= perSecond then
    return {'WAITING',tostring(rank+1)}
end
redis.call('ZREM',queue,ticket)
redis.call('ZREM',expiries,ticket)
redis.call('HDEL',owners,ticket)
if redis.call('INCR',quota) == 1 then redis.call('EXPIRE',quota,1) end
redis.call('HSET',prefix .. 'token:' .. token,'subject',subject)
redis.call('EXPIRE',prefix .. 'token:' .. token,60)
redis.call('SET',prefix .. 'admitted:' .. ticket,token,'EX',60)
redis.call('SET',userKey,ticket,'EX',60)
return {'ADMITTED',token}
