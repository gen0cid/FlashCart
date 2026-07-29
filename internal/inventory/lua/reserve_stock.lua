local available=tonumber(redis.call('HGET',KEYS[1],'available') or '-1')
local quantity=tonumber(ARGV[1])
if available < quantity then return 0 end
redis.call('HINCRBY',KEYS[1],'available',-quantity)
redis.call('HINCRBY',KEYS[1],'reserved',quantity)
redis.call('PEXPIRE',KEYS[1],ARGV[2])
return 1
