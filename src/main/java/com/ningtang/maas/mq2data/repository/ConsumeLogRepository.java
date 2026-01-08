package com.ningtang.maas.mq2data.repository;

import com.ningtang.maas.mq2data.model.MqConsumeLog;

public interface ConsumeLogRepository {
    int save(MqConsumeLog log);
}
