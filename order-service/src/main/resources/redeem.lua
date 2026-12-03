-- A failed database commit can be retried with the same order request.
if redis.call('HGET',KEYS[1],'subject') ~= ARGV[1] then return 0 end
local bound = redis.call('HGET',KEYS[1],'request')
if bound and bound ~= ARGV[2] then return 0 end
redis.call('HSET',KEYS[1],'request',ARGV[2])
return 1
