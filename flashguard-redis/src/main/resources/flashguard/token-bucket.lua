-- Store integer milli-permits. Redis time is shared by all replicas.
local cap,rate,cost=tonumber(ARGV[1])*1000,tonumber(ARGV[2]),tonumber(ARGV[3])*1000
local t=redis.call('TIME')
local now=tonumber(t[1])*1000+math.floor(tonumber(t[2])/1000)
local previous=redis.call('HMGET',KEYS[1],'time','balance')
local last=tonumber(previous[1]) or now
local ttl=math.ceil(cap/rate)
local elapsed=math.max(0, math.min(ttl,now-last))
local balance=math.min(cap,(tonumber(previous[2]) or cap)+elapsed*rate)
local result
if balance>=cost then
    balance=balance-cost
    result=math.floor(balance/1000)
else
    result=-(math.ceil((cost-balance)/rate)*1000001+math.floor(balance/1000))
end
redis.call('HSET',KEYS[1],'balance',balance,'time',math.max(last,now))
redis.call('PEXPIRE',KEYS[1],ttl+math.max(0,last-now))
return result
