package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.NotNull;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.PostConstruct;
import javax.annotation.Resource;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * 优惠券订单服务实现类
 * <p>
 * 本类实现了高并发秒杀场景下的异步订单处理，核心设计思路：
 * <ul>
 *     <li><b>前置校验</b>：通过 Lua 脚本在 Redis 端原子化完成库存检查、防重复购买校验</li>
 *     <li><b>异步解耦</b>：使用 Redis Stream 作为消息队列，将下单请求与数据库操作解耦</li>
 *     <li><b>可靠消费</b>：基于 Redis Stream 的 Pending List 机制处理消费失败或宕机恢复</li>
 *     <li><b>兜底保障</b>：Redisson 分布式锁防止极端并发下的竞态条件</li>
 * </ul>
 * </p>
 * <p>
 * <b>秒杀流程：</b>
 * <ol>
 *     <li>用户请求 → 执行 Lua 脚本（seckill.lua）进行原子化校验</li>
 *     <li>校验通过 → Lua 脚本扣减 Redis 库存并向 Stream 投递消息</li>
 *     <li>返回订单号给用户，实现 "准实时" 响应</li>
 *     <li>后台线程从 Stream 消费消息，异步完成数据库订单创建</li>
 * </ol>
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
@Slf4j
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    @Resource
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private RedisIdWorker redisIdWorker;

    @Resource
    private RedissonClient redissonClient;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    /**
     * 自身代理对象，用于在同类方法调用时获取 Spring 代理（从而触发事务注解）。
     * <p>
     * 使用 @Lazy 延迟注入，避免与 Redis 初始化形成循环依赖。
     * 例如：handleVoucherOrder 中调用 createVoucherOrder 需要通过代理对象
     * 才能确保 @Transactional 事务注解生效。
     * </p>
     */
    @Resource
    @Lazy
    private IVoucherOrderService voucherOrderService;

    // 秒杀 Lua 脚本：校验库存、防重、扣减库存、记录用户、发送消息
    // 返回：0=成功, 1=库存不足, 2=重复下单
    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;

    // 回滚 Lua 脚本：MySQL 扣减失败时回补 Redis 库存并移除用户记录
    private static final DefaultRedisScript<Long> ROLLBACK_SCRIPT;

    /**
     * 异步订单处理线程池，单线程消费 Stream 消息队列。
     * <p>
     * 设计为单线程的原因：
     * - 下单是 IO 密集型操作（数据库写入）
     * - Redis Stream 本身支持多消费者组，但单机单消费者足够应对
     * - 简化并发控制，避免多线程消费同一消息导致的复杂性
     * </p>
     */
    private static final ExecutorService SECKILL_ORDER_EXECUTOR = Executors.newSingleThreadExecutor();

    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);

        ROLLBACK_SCRIPT = new DefaultRedisScript<>();
        ROLLBACK_SCRIPT.setLocation(new ClassPathResource("rollback.lua"));
        ROLLBACK_SCRIPT.setResultType(Long.class);
    }

    /**
     * 初始化订单消费监听器，在 Bean 创建后启动后台线程消费 Stream 消息。
     * <p>
     * 消费逻辑：
     * <ol>
     *     <li>使用阻塞读取（block 2秒）监听新消息，无消息时休眠减少 CPU 占用</li>
     *     <li>消费成功后调用 XACK 确认消息，从 Pending List 移除</li>
     *     <li>消费异常时调用 handlePendingList() 处理积压消息，确保消息不丢失</li>
     * </ol>
     * </p>
     */
    @PostConstruct
    private void init() {
        SECKILL_ORDER_EXECUTOR.submit(() -> {
            String queueName = "stream.orders";
            while (true) {
                try {
                    // 1. 阻塞读取 Stream 新消息（阻塞 2 秒，count=1 逐条处理）
                    List<MapRecord<String, Object, Object>> list = stringRedisTemplate.opsForStream().read(
                            Consumer.from("g1", "c1"),  // 消费者组 g1，消费者 c1
                            StreamReadOptions.empty().count(1).block(Duration.ofSeconds(2)),
                            StreamOffset.create(queueName, ReadOffset.lastConsumed())
                    );

                    // 2. 未获取到消息，继续下一轮循环
                    if (list == null || list.isEmpty()) {
                        continue;
                    }

                    // 3. 解析消息内容
                    MapRecord<String, Object, Object> record = list.get(0);
                    Map<Object, Object> values = record.getValue();
                    VoucherOrder voucherOrder = BeanUtil.fillBeanWithMap(values, new VoucherOrder(), true);

                    // 4. 异步处理订单（数据库写入）
                    handleVoucherOrder(voucherOrder);

                    // 5. 确认消息（ACK），从 Pending List 移除
                    stringRedisTemplate.opsForStream().acknowledge(queueName, "g1", record.getId());

                } catch (Exception e) {
                    log.error("订单消息消费异常", e);
                    // 异常时处理 Pending List，确保消息不丢失
                    handlePendingList();
                }
            }
        });
    }

    /**
     * 处理 Redis Stream 的 Pending List（PEL）中积压的未确认消息。
     * <p>
     * <b>触发场景：</b>
     * <ul>
     *     <li>消费者处理消息后崩溃，未来得及 ACK</li>
     *     <li>业务处理异常，消息未成功消费</li>
     * </ul>
     * </p>
     * <p>
     * <b>处理机制：</b>
     * 使用 XREADGROUP 配合 ID "0" 读取当前消费者所有未确认（Pending）的消息，
     * 逐条重试处理，成功后 ACK。死循环 + 异常降级确保积压消息最终被消费。
     * </p>
     */
    private void handlePendingList() {
        String queueName = "stream.orders";
        while (true) {
            try {
                // 读取 Pending List 中的消息（ID "0" 表示从最早的 Pending 消息开始）
                List<MapRecord<String, Object, Object>> list = stringRedisTemplate.opsForStream().read(
                        Consumer.from("g1", "c1"),
                        StreamReadOptions.empty().count(1),
                        StreamOffset.create(queueName, ReadOffset.from("0"))
                );

                // Pending List 已清空，退出循环
                if (list == null || list.isEmpty()) {
                    break;
                }

                // 解析并处理消息
                MapRecord<String, Object, Object> record = list.get(0);
                Map<Object, Object> values = record.getValue();
                VoucherOrder voucherOrder = BeanUtil.fillBeanWithMap(values, new VoucherOrder(), true);

                handleVoucherOrder(voucherOrder);

                // ACK 确认，从 Pending List 移除
                stringRedisTemplate.opsForStream().acknowledge(queueName, "g1", record.getId());

            } catch (Exception e) {
                log.error("Pending List 消息处理异常", e);
                // 短暂休眠后重试，避免高频异常导致 CPU 飙升
                try {
                    Thread.sleep(20);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(ex);
                }
            }
        }
    }

    /**
     * 异步处理订单消息，完成数据库层面的订单创建。
     * <p>
     * <b>并发控制：</b>
     * 虽然 Lua 脚本已在 Redis 层做前置校验，但数据库层面仍使用 Redisson 分布式锁
     * 作为兜底保障，防止极端情况下（如 Redis 与 DB 数据不一致）的并发问题。
     * </p>
     *
     * @param voucherOrder 从 Stream 解析出的订单信息
     * @throws RuntimeException 加锁失败或订单创建失败时抛出
     */
    private void handleVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();

        // 使用 Redisson 分布式锁兜底，锁粒度为用户级别（一人一单）
        RLock lock = redissonClient.getLock("lock:order:" + userId);
        boolean isLock = lock.tryLock();

        if (!isLock) {
            // 理论上 Lua 脚本已过滤重复购买，此处为兜底保护
            throw new RuntimeException("获取分布式锁失败，可能存在并发冲突");
        }

        try {
            // 通过代理对象调用，确保事务注解生效
            voucherOrderService.createVoucherOrder(voucherOrder);
        } finally {
            lock.unlock();
        }
    }

    /**
     * 秒杀优惠券入口（Redis Stream 异步方案）。
     * <p>
     * <b>执行流程：</b>
     * <ol>
     *     <li>生成全局唯一订单号（基于 Redis 自增 + 时间戳）</li>
     *     <li>执行 Lua 脚本进行原子化校验（库存、防重）</li>
     *     <li>校验通过：Lua 脚本内部完成库存扣减并投递 Stream 消息</li>
     *     <li>立即返回订单号给用户，实现高性能响应</li>
     * </ol>
     * </p>
     * <p>
     * <b>注意：</b> 真正的数据库订单创建由后台线程异步消费 Stream 完成。
     * </p>
     *
     * @param voucherId 优惠券 ID
     * @return 成功返回订单号，失败返回库存不足或重复下单提示
     */
    @Override
    public Result seckillVoucher(Long voucherId) {
        UserDTO user = UserHolder.getUser();
        Long orderId = redisIdWorker.nextId("order");

        // 执行 Lua 脚本：校验 + 扣库存 + 发消息
        Long res = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(),
                user.getId().toString(),
                orderId.toString()
        );

        int r = res.intValue();
        if (r != 0) {
            // 1=库存不足, 2=重复下单
            return Result.fail(r == 1 ? "库存不足" : "禁止重复下单");
        }

        // 返回订单号，异步处理后续流程
        return Result.ok(orderId);
    }

    /**
     * 同步创建优惠券订单（供异步消费者调用）。
     * <p>
     * <b>幂等性保障：</b>
     * 此方法由 handleVoucherOrder 通过代理对象调用，已在外层加锁，
     * 且数据库层面 voucher_id + user_id 有唯一约束兜底。
     * </p>
     *
     * @param voucherOrder 订单信息（包含用户ID、优惠券ID、订单ID）
     */
    @Override
    @Transactional(rollbackFor = Exception.class)
    public void createVoucherOrder(VoucherOrder voucherOrder) {
        Long voucherId = voucherOrder.getVoucherId();
        Long userId = voucherOrder.getUserId();

        // 乐观锁扣减库存（stock > 0 条件防止超卖）
        boolean isSuccess = seckillVoucherService.update(
                new LambdaUpdateWrapper<SeckillVoucher>()
                        .eq(SeckillVoucher::getVoucherId, voucherId)
                        .gt(SeckillVoucher::getStock, 0)
                        .setSql("stock = stock - 1")
        );

        if (!isSuccess) {
            // MySQL 扣减失败，回滚 Redis 库存并移除用户购买记录
            rollbackRedisStock(voucherId, userId);
            throw new RuntimeException("库存不足，扣减失败");
        }

        // 保存订单记录
        this.save(voucherOrder);
    }

    // 回滚 Redis 库存，允许用户重新抢购
    private void rollbackRedisStock(Long voucherId, Long userId) {
        try {
            stringRedisTemplate.execute(
                    ROLLBACK_SCRIPT,
                    Collections.emptyList(),
                    voucherId.toString(),
                    userId.toString()
            );
            log.info("Redis 库存回滚成功: voucherId={}, userId={}", voucherId, userId);
        } catch (Exception e) {
            // 回滚失败，依赖定时任务兜底补偿
            log.error("Redis 库存回滚失败: voucherId={}, userId={}", voucherId, userId, e);
        }
    }

    /**
     * 【已弃用】同步秒杀方案（仅作历史参考）。
     * <p>
     * 此方案为早期实现，采用数据库乐观锁 + Redisson 分布式锁同步处理。
     * 并发性能受限于数据库连接池和锁粒度，仅适用于低并发场景或演示用途。
     * 当前线上使用 {@link #seckillVoucher(Long)} 的 Lua + Stream 异步方案。
     * </p>
     *
     * @param voucherId 优惠券 ID
     * @return 下单结果
     */
    @Override
    @NotNull
    @Transactional(rollbackFor = Exception.class)
    public Result getResult(Long voucherId) {
        Long userId = UserHolder.getUser().getId();

        // 再次检查是否已购买（数据库层最终校验）
        Long count = lambdaQuery()
                .eq(VoucherOrder::getVoucherId, voucherId)
                .eq(VoucherOrder::getUserId, userId)
                .count();
        if (count > 0) {
            return Result.fail("禁止重复购买");
        }

        // 乐观锁扣减库存
        boolean isSuccess = seckillVoucherService.update(
                new LambdaUpdateWrapper<SeckillVoucher>()
                        .eq(SeckillVoucher::getVoucherId, voucherId)
                        .gt(SeckillVoucher::getStock, 0)
                        .setSql("stock = stock - 1")
        );

        if (!isSuccess) {
            return Result.fail("库存不足");
        }

        // 创建订单
        VoucherOrder voucherOrder = new VoucherOrder();
        Long orderId = redisIdWorker.nextId("order");
        voucherOrder.setVoucherId(voucherId);
        voucherOrder.setUserId(userId);
        voucherOrder.setId(orderId);
        this.save(voucherOrder);

        return Result.ok(orderId);
    }
}
