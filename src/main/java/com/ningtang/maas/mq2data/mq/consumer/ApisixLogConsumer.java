package com.ningtang.maas.mq2data.mq.consumer;

import com.ningtang.maas.mq2data.config.RocketMQProperties;
import com.ningtang.maas.mq2data.mq.service.ConsumeLogService;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyContext;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.springframework.stereotype.Component;

import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class ApisixLogConsumer {

    private final RocketMQProperties props;
    private final ConsumeLogService service;

    private DefaultMQPushConsumer consumer;

    @PostConstruct
    public void start() throws MQClientException {
        var c = props.getConsumer();

        consumer = new DefaultMQPushConsumer(c.getGroup());
        consumer.setNamesrvAddr(props.getNameServer());

        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_TIMESTAMP);
        consumer.setConsumeTimestamp(c.getConsumeFromTimestamp());

        consumer.setConsumeThreadMin(c.getThreadMin());
        consumer.setConsumeThreadMax(c.getThreadMax());
        consumer.setConsumeMessageBatchMaxSize(c.getBatchSize());
        consumer.setMaxReconsumeTimes(c.getMaxReconsumeTimes());

        consumer.subscribe(props.getTopic(), "*");

        consumer.registerMessageListener((List<MessageExt> msgs, ConsumeConcurrentlyContext ctx) -> {

            boolean needRetry = false;

            for (MessageExt msg : msgs) {
                boolean ok = service.handle(msg);
                if (!ok) {
                    needRetry = true;
                    // 不要 break/return，继续把本批其它消息处理掉
                }
            }

            return needRetry
                    ? ConsumeConcurrentlyStatus.RECONSUME_LATER
                    : ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });

        consumer.start();
        log.info("Consumer started. nameServer={}, group={}, topic={}",
                props.getNameServer(), c.getGroup(), props.getTopic());
    }

    @PreDestroy
    public void stop() {
        if (consumer != null) {
            consumer.shutdown();
            log.info("Consumer shutdown.");
        }
    }
}
