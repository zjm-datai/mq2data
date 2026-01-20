package com.ningtang.maas.mq2data.model;

import java.time.LocalDateTime;
import lombok.Data;

@Data
public class MqConsumeLog {
    private Long id;
    private String maasAuthToken;

    private String msgId;
    private Integer recordIndex;

    private String topic;
    private String tags;
    private String messageKeys;
    private String body;

    private String routeId;

    // NOT NULL in DB, so always write 0 if unknown
    private Integer promptTokens;
    private Integer completionTokens;
    private Integer totalTokens;

    private String parseStatus; // OK/ UNSUPPORTED / ERROR
    private String parseNote; // reason

    private Integer httpStatus;

    private LocalDateTime createTime;
}
