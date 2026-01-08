package com.ningtang.maas.mq2data.repository;

import lombok.RequiredArgsConstructor;
import com.ningtang.maas.mq2data.mapper.MqConsumeLogMapper;
import com.ningtang.maas.mq2data.model.MqConsumeLog;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class MybatisConsumeLogRepository implements ConsumeLogRepository {

    private final MqConsumeLogMapper mapper;

    @Override
    public int save(MqConsumeLog log) {
        return mapper.insert(log);
    }
}