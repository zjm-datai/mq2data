package com.ningtang.maas.mq2data.mq.parser;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

@Slf4j
@Component
public class FastjsonApisixLogParser implements ApisixLogParser {
    @Override
    public List<ParseResult> parseMany(String rawBody) {
        if (!StringUtils.hasText(rawBody)) {
            return Collections.singletonList(ParseResult.builder()
                    .recordIndex(0)
                    .status(ParseResult.Status.UNSUPPORTED)
                    .note("empty_body")
                    .build());
        }

        Object outer;

        try {
            outer = JSON.parse(rawBody);
        } catch (Exception e) {
            return Collections.singletonList(ParseResult.builder()
                    .recordIndex(0)
                    .status(ParseResult.Status.UNSUPPORTED)
                    .note("outer_not_json")
                    .build());
        }

        if (outer instanceof JSONArray arr) {
            if (arr.isEmpty()) {
                return Collections.singletonList(ParseResult.builder()
                        .recordIndex(0)
                        .status(ParseResult.Status.UNSUPPORTED)
                        .note("outer_empty_array")
                        .build());
            }

            List<ParseResult> out = new ArrayList<>(arr.size());
            for (int i = 0; i < arr.size(); i++) {
                Object item = arr.get(i);
                if (!(item instanceof JSONObject obj)) {
                    out.add(ParseResult.builder()
                            .recordIndex(i)
                            .status(ParseResult.Status.UNSUPPORTED)
                            .note("array_item_not_object")
                            .build());
                    continue;
                }
                out.add(parseOne(obj, i));
            }

            return out;
        }

        if (outer instanceof JSONObject obj) {
            return Collections.singletonList(parseOne(obj, 0));
        }

        return Collections.singletonList(ParseResult.builder()
                .recordIndex(0)
                .status(ParseResult.Status.UNSUPPORTED)
                .note("outer_not_array_or_object")
                .build());
    }

    @Override
    public ParseResult parseOne(JSONObject logJson, int recordIndex) {
        String routeId = logJson.getString("route_id");
        String massAuthToken = extractBearerToken(logJson);

        Integer httpStatus = null;
        JSONObject response = logJson.getJSONObject("response");
        if (response != null) {
            httpStatus = response.getInteger("status");
        }

        ParseResult.ParseResultBuilder b = ParseResult.builder()
                .recordIndex(recordIndex)
                .routeId(routeId)
                .maasAuthToken(massAuthToken)
                .httpStatus(httpStatus);

        String respBody = response != null ? response.getString("body") : null;
        if (!StringUtils.hasText(respBody)) {
            return b.status(ParseResult.Status.UNSUPPORTED)
                    .note("response_body_empty")
                    .build();
        }

        String body = respBody.trim();

        // SSE stream
        if (looksLikeSse(body)) {
            Usage u = parseUsageFromSse(body);
            if (u.foundUsage) {
                return b.status(ParseResult.Status.OK)
                        .note("sse_usage")
                        .promptTokens(u.promptTokens)
                        .completionTokens(u.completionTokens)
                        .totalTokens(u.totalTokens)
                        .build();
            }
            return b.status(ParseResult.Status.UNSUPPORTED)
                    .note("sse_no_usage")
                    .build();
        }

        // Normal JSON
        try {
            JSONObject obj = JSON.parseObject(body);
            if (obj == null) {
                return b.status(ParseResult.Status.UNSUPPORTED).note("response_body_not_json").build();
            }

            // Error JSON
            JSONObject err = obj.getJSONObject("error");
            if (err != null) {
                String msg = err.getString("message");
                Object code = err.get("code");
                return b.status(ParseResult.Status.ERROR)
                        .note("api_error:" + (code != null ? code : "unknown") + ":" + safeNote(msg))
                        .build();
            }

            // Success JSON usage
            JSONObject usage = obj.getJSONObject("usage");
            if (usage != null) {
                return b.status(ParseResult.Status.OK)
                        .note("json_usage")
                        .promptTokens(usage.getInteger("prompt_tokens"))
                        .completionTokens(usage.getInteger("completion_tokens"))
                        .totalTokens(usage.getInteger("total_tokens"))
                        .build();
            }

            return b.status(ParseResult.Status.UNSUPPORTED)
                    .note("json_no_usage")
                    .build();

        } catch (Exception e) {
            return b.status(ParseResult.Status.UNSUPPORTED)
                    .note("json_parse_fail:" + safeNote(e.getClass().getSimpleName()))
                    .build();
        }

    }

    private String extractBearerToken(JSONObject logJson) {
        JSONObject request = logJson.getJSONObject("request");
        if (request == null) return null;
        JSONObject headers = request.getJSONObject("headers");
        if (headers == null) return null;

        String token = headers.getString("authorization");
        if (!StringUtils.hasText(token)) return null;

        String t = token.trim();
        if (t.regionMatches(true, 0, "bearer ", 0, 7)) {
            return t.substring(7).trim();
        }
        return t;
    }

    private boolean looksLikeSse(String body) {
        return body.startsWith("data:") || body.contains("\ndata:");
    }

    private Usage parseUsageFromSse(String body) {
        Usage out = new Usage();
        String[] lines = body.split("\n");
        for (String line : lines) {
            line = line.trim();
            if (!line.startsWith("data:")) continue;

            String payload = line.substring(5).trim();
            if (!StringUtils.hasText(payload)) continue;
            if ("[DONE]".equals(payload)) continue;

            try {
                JSONObject event = JSON.parseObject(payload);
                if (event == null) continue;

                JSONObject usage = event.getJSONObject("usage");
                if (usage != null) {
                    Integer pt = usage.getInteger("prompt_tokens");
                    Integer ct = usage.getInteger("completion_tokens");
                    Integer tt = usage.getInteger("total_tokens");
                    if (pt != null) out.promptTokens = pt;
                    if (ct != null) out.completionTokens = ct;
                    if (tt != null) out.totalTokens = tt;
                    out.foundUsage = true;
                }
            } catch (Exception ignore) {
                // ignore non-json data lines
            }
        }
        return out;
    }

    private String safeNote(String s) {
        if (!StringUtils.hasText(s)) return "empty";
        String t = s.replace('\n', ' ').replace('\r', ' ').trim();
        return t.length() > 120 ? t.substring(0, 120) : t;
    }

    private static class Usage {
        boolean foundUsage = false;
        Integer promptTokens;
        Integer completionTokens;
        Integer totalTokens;
    }
}