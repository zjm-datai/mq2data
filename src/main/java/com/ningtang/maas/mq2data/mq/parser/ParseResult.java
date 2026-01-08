package com.ningtang.maas.mq2data.mq.parser;
import lombok.Builder;
import lombok.Data;

@Data
@Builder
public class ParseResult {
    public enum Status { OK, UNSUPPORTED, ERROR }

    private Status status;
    private String note;

    private String routeId;
    private String massAuthToken;
    private Integer httpStatus;

    private Integer promptTokens;
    private Integer completionTokens;
    private Integer totalTokens;
}
