package com.hmdp.job;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.service.ISeckillVoucherService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.time.LocalDateTime;
import java.util.List;

/**
 * 库存对账补偿定时任务
 * <p>
 * 解决 "少卖" 问题：当 Redis 扣减成功但 MySQL 扣减失败时，
 * 定时比对两者差异，将 Redis 多扣的库存回补，确保最终一致性。
 * </p>
 */
@Slf4j
@Component
public class StockReconciliationJob {

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    private ISeckillVoucherService seckillVoucherService;

    /**
     * 每分钟执行一次对账补偿
     * <p>
     * 扫描进行中的秒杀券，比对 Redis 与 MySQL 库存差异：
     * - Redis 库存 < MySQL 库存：说明少卖了，回补 Redis 库存
     * - Redis 库存 > MySQL 库存：正常情况（Redis 前置扣减）
     * </p>
     */
    @Scheduled(fixedRate = 60000)
    public void reconcile() {
        // 查询进行中的秒杀券（未结束且有库存）
        List<SeckillVoucher> vouchers = seckillVoucherService.list(
                new LambdaQueryWrapper<SeckillVoucher>()
                        .gt(SeckillVoucher::getEndTime, LocalDateTime.now())
                        .gt(SeckillVoucher::getStock, 0)
        );

        if (vouchers.isEmpty()) {
            return;
        }

        int totalCompensated = 0;

        for (SeckillVoucher voucher : vouchers) {
            try {
                int compensated = compensateStock(voucher);
                totalCompensated += compensated;
            } catch (Exception e) {
                log.error("库存补偿失败: voucherId={}", voucher.getVoucherId(), e);
            }
        }

        if (totalCompensated > 0) {
            log.info("库存对账完成，共回补 {} 件库存", totalCompensated);
        }
    }

    /**
     * 对单个券进行库存补偿
     *
     * @param voucher 秒杀券信息
     * @return 回补的库存数量
     */
    private int compensateStock(SeckillVoucher voucher) {
        Long voucherId = voucher.getVoucherId();
        String stockKey = "seckill:stock:" + voucherId;

        String redisStockStr = stringRedisTemplate.opsForValue().get(stockKey);

        // Redis 无库存记录，跳过
        if (redisStockStr == null) {
            return 0;
        }

        int redisStock = Integer.parseInt(redisStockStr);
        int mysqlStock = voucher.getStock();

        // Redis 库存 >= MySQL 库存，无需补偿
        if (redisStock >= mysqlStock) {
            return 0;
        }

        // 计算差异并回补（使用 incr 避免覆盖并发修改）
        int diff = mysqlStock - redisStock;
        Long actualIncrement = stringRedisTemplate.opsForValue().increment(stockKey, diff);

        log.info("库存补偿: voucherId={}, MySQL库存={}, Redis库存={}, 回补数量={}, 补偿后Redis={}",
                voucherId, mysqlStock, redisStock, diff, actualIncrement);

        return diff;
    }
}
