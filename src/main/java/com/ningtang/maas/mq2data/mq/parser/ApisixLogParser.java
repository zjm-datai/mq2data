package com.ningtang.maas.mq2data.mq.parser;

public interface ApisixLogParser {
    ParsedConsumeLog parse(String rawBody);
}
