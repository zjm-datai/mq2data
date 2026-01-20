package com.ningtang.maas.mq2data.mq.parser;

import com.alibaba.fastjson.JSONObject;

import java.util.List;

public interface ApisixLogParser {

    ParseResult parseOne(JSONObject logJson, int recordIndex);

    List<ParseResult> parseMany(String rawBody);
}
