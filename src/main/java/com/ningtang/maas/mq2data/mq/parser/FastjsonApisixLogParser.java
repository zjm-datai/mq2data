package com.ningtang.maas.mq2data.mq.parser;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONException;
import com.alibaba.fastjson.JSONObject;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

@Slf4j
@Component
public class FastjsonApisixLogParser implements ApisixLogParser {

    @Override
    public ParsedConsumeLog parse(String rawBody) {
        if (!StringUtils.hasText(rawBody)) {
            return ParsedConsumeLog.builder().build();
        }

        Object parsed = JSON.parse(rawBody);
        JSONObject logJson;

        if (parsed instanceof JSONArray arr) {
            if (arr.isEmpty()) {
                return ParsedConsumeLog.builder().build();
            }
            logJson = arr.getJSONObject(0);
        } else if (parsed instanceof JSONObject obj) {
            logJson = obj;
        } else {
            return ParsedConsumeLog.builder().build();
        }

        String routeId = logJson.getString("route_id");

        // response.body -> usage
        JSONObject responseJson = logJson.getJSONObject("response");
        String responseBodyStr = responseJson != null ? responseJson.getString("body") : null;

        Integer promptTokens = null, completionTokens = null, totalTokens = null;
        if (StringUtils.hasText(responseBodyStr)) {
            try {
                JSONObject aiJson = JSON.parseObject(responseBodyStr);
                if (aiJson != null) {
                    JSONObject usage = aiJson.getJSONObject("usage");
                    if (usage != null) {
                        promptTokens = usage.getInteger("prompt_tokens");
                        completionTokens = usage.getInteger("completion_tokens");
                        totalTokens = usage.getInteger("total_tokens");
                    }
                }
            } catch (JSONException e) {
                log.debug("response.body not json; usage skipped.");
            }
        }

        String maasAuthToken = null;
        JSONObject requestJson = logJson.getJSONObject("request");
        if (requestJson != null) {
            JSONObject headers = requestJson.getJSONObject("headers");
            if (headers != null) {
                String token = headers.getString("authorization");
                if (token != null) {
                    maasAuthToken = token.toLowerCase().startsWith("bearer ")
                            ? token.substring(7)
                            : token;
                }
            }
        }

        return ParsedConsumeLog.builder()
                .routeId(routeId)
                .promptTokens(promptTokens)
                .completionTokens(completionTokens)
                .totalTokens(totalTokens)
                .maasAuthTokens(maasAuthToken)
                .build();
    }
}
