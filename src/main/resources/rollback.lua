-- 库存回滚脚本：当 MySQL 扣减失败时，回补 Redis 库存并移除用户购买记录
local voucherId = ARGV[1]
local userId = ARGV[2]

local stockKey = 'seckill:stock:' .. voucherId
local orderKey = 'seckill:order:' .. voucherId

-- 回补库存
redis.call('incrby', stockKey, 1)
-- 移除用户购买记录，允许用户重新抢购
redis.call('srem', orderKey, userId)

return 0
