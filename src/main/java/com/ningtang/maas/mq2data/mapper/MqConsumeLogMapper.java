package com.ningtang.maas.mq2data.mapper;

import com.ningtang.maas.mq2data.model.MqConsumeLog;
import org.apache.ibatis.annotations.Mapper;

@Mapper
public interface MqConsumeLogMapper {
    int insert(MqConsumeLog log);
}
