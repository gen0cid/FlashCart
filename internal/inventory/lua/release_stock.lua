local reserved=tonumber(redis.call('HGET',KEYS[1],'reserved') or '0')
local quantity=tonumber(ARGV[1])
if reserved < quantity then return 0 end
redis.call('HINCRBY',KEYS[1],'reserved',-quantity)
redis.call('HINCRBY',KEYS[1],'available',quantity)
return 1
