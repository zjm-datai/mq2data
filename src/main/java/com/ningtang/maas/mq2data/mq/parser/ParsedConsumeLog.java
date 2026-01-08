package com.ningtang.maas.mq2data.mq.parser;

import lombok.Builder;
import lombok.Data;

@Data
@Builder
public class ParsedConsumeLog {
    private String routeId;
    private Integer promptTokens;
    private Integer completionTokens;
    private Integer totalTokens;
    private String maasAuthTokens;
}