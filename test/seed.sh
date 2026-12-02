#!/bin/sh
# Fills the local source Redis with ~126k keys of every type, some TTLs and a few big keys.
set -e
R="redis-cli -h redis-src -a srcpass --no-auth-warning"

$R FLUSHALL
$R DEBUG POPULATE 100000 str 64 > /dev/null

$R EVAL "
for i = 1, 5000 do
  redis.call('HSET', 'hash:'..i, 'a', i, 'b', 'x')
  redis.call('RPUSH', 'list:'..i, 1, 2, 3)
  redis.call('SADD', 'set:'..i, 'a', 'b', i)
  redis.call('ZADD', 'zset:'..i, i, 'm'..i, i + 0.5, 'n'..i)
  redis.call('XADD', 'stream:'..i, '*', 'f', i)
  if i % 2 == 0 then redis.call('PEXPIRE', 'hash:'..i, 3600000) end
end
redis.call('XGROUP', 'CREATE', 'stream:1', 'g1', '0')
redis.call('SET', 'bin:\0\255key', 'binary key')
return 1" 0 > /dev/null

# Big keys: copied in chunks, never with one DUMP.
$R EVAL "for i = 1, 200000 do redis.call('HSET', 'big:hash', 'f'..i, string.rep('v', 50)) end return 1" 0 > /dev/null
$R EVAL "for i = 1, 300000 do redis.call('RPUSH', 'big:list', i) end return 1" 0 > /dev/null
$R EVAL "redis.call('SET', 'big:string', string.rep('x', 20 * 1024 * 1024)) return 1" 0 > /dev/null
$R EVAL "for i = 1, 100000 do redis.call('ZADD', 'big:zset', i, 'm'..i) end return 1" 0 > /dev/null

echo "source keys: $($R DBSIZE)"
