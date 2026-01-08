package com.ningtang.maas.mq2data.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "rocketmq")
public class RocketMQProperties {
    private String nameServer;
    private String topic;

    private Consumer consumer = new Consumer();

    @Data
    public static class Consumer {
        private String group;
        private String consumeFromTimestamp;
        private int threadMin = 10;
        private int threadMax = 30;
        private int batchSize = 1;
        private int maxReconsumeTimes = 16;
    }
}
