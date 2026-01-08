Got it. Best practice here is:

* **Never block/RECONSUME just because the message format is “unknown”.**
* For **unknown/unsupported formats**: **store the raw `body`** + **mark a flag/status** so you can query & backfill later.
* Only **retry** when it’s a **DB / infrastructure** problem.

To do that cleanly, you add **2 small columns** to your table, then update parser + service:

* `parse_status` (OK / UNSUPPORTED / ERROR)
* `parse_note` (short reason like “outer_not_json”, “sse_no_usage”, “usage_missing”…)

---

## 1) DB DDL (recommended)

```sql
ALTER TABLE mq_consume_log
  ADD COLUMN parse_status VARCHAR(16) NOT NULL DEFAULT 'OK' COMMENT 'OK/UNSUPPORTED/ERROR',
  ADD COLUMN parse_note   VARCHAR(255) DEFAULT NULL COMMENT 'why unsupported/error';
```

Optional but useful:

```sql
ALTER TABLE mq_consume_log
  ADD COLUMN http_status INT DEFAULT NULL COMMENT 'apisix response status';
```

---

## 2) Update Entity: `MqConsumeLog`

```java
package com.ningtang.maas.mq2data.model;

import java.time.LocalDateTime;
import lombok.Data;

@Data
public class MqConsumeLog {
    private Long id;

    // NOTE: keep your existing naming
    private String massAuthToken;

    private String msgId;
    private String topic;
    private String tags;
    private String messageKeys;
    private String body;

    private String routeId;

    // NOT NULL in DB, so always write 0 if unknown
    private Integer promptTokens;
    private Integer completionTokens;
    private Integer totalTokens;

    // new fields
    private String parseStatus; // OK / UNSUPPORTED / ERROR
    private String parseNote;   // reason

    // optional
    private Integer httpStatus;

    private LocalDateTime createTime;
}
```

---

## 3) Parser result model (new): `ParseResult`

Instead of “always parse tokens”, return a normalized result that can represent “unsupported”.

```java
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
```

Interface:

```java
package com.ningtang.maas.mq2data.mq.parser;

public interface ApisixLogParser {
    ParseResult parse(String rawBody);
}
```

---

## 4) Robust parser: supports JSON success / JSON error / SSE / unknown

```java
package com.ningtang.maas.mq2data.mq.parser;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

@Slf4j
@Component
public class FastjsonApisixLogParser implements ApisixLogParser {

    @Override
    public ParseResult parse(String rawBody) {
        if (!StringUtils.hasText(rawBody)) {
            return ParseResult.builder()
                    .status(ParseResult.Status.UNSUPPORTED)
                    .note("empty_body")
                    .build();
        }

        JSONObject logJson = extractFirstObject(rawBody);
        if (logJson == null) {
            return ParseResult.builder()
                    .status(ParseResult.Status.UNSUPPORTED)
                    .note("outer_not_json_array_or_object")
                    .build();
        }

        String routeId = logJson.getString("route_id");
        String massAuthToken = extractBearerToken(logJson);

        Integer httpStatus = null;
        JSONObject response = logJson.getJSONObject("response");
        if (response != null) httpStatus = response.getInteger("status");

        // default tokens are null here; caller will write 0 to DB if null
        ParseResult.ParseResultBuilder b = ParseResult.builder()
                .routeId(routeId)
                .massAuthToken(massAuthToken)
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
            // SSE but no usage => store raw, mark unsupported (or OK with note, your call)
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
                // still store raw, mark error (not retryable)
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

            // JSON but no usage
            return b.status(ParseResult.Status.UNSUPPORTED)
                    .note("json_no_usage")
                    .build();

        } catch (Exception e) {
            return b.status(ParseResult.Status.UNSUPPORTED)
                    .note("json_parse_fail:" + safeNote(e.getClass().getSimpleName()))
                    .build();
        }
    }

    private JSONObject extractFirstObject(String rawBody) {
        try {
            Object parsed = JSON.parse(rawBody);
            if (parsed instanceof JSONArray arr) {
                if (arr.isEmpty()) return null;
                return arr.getJSONObject(0);
            }
            if (parsed instanceof JSONObject obj) {
                return obj;
            }
            return null;
        } catch (Exception e) {
            return null;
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
```

---

## 5) Service: always save raw body; mark status; retry only on DB errors

Key rules:

* Unsupported format => **save + return true**
* API error (404, etc.) => **save + return true**
* DB error => **return false** (RocketMQ will retry)

```java
package com.ningtang.maas.mq2data.mq.service;

import com.ningtang.maas.mq2data.model.MqConsumeLog;
import com.ningtang.maas.mq2data.mq.parser.ApisixLogParser;
import com.ningtang.maas.mq2data.mq.parser.ParseResult;
import com.ningtang.maas.mq2data.repository.ConsumeLogRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.common.message.MessageExt;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;

@Slf4j
@Service
@RequiredArgsConstructor
public class ConsumeLogService {

    private final ApisixLogParser parser;
    private final ConsumeLogRepository repository;

    public boolean handle(MessageExt message) {
        String msgId = message.getMsgId();
        String body = new String(message.getBody(), StandardCharsets.UTF_8);

        try {
            ParseResult r = parser.parse(body);

            MqConsumeLog entity = new MqConsumeLog();
            entity.setMsgId(msgId);
            entity.setTopic(message.getTopic());
            entity.setTags(message.getTags());
            entity.setMessageKeys(message.getKeys());
            entity.setBody(body);

            entity.setRouteId(r.getRouteId());
            entity.setMassAuthToken(r.getMassAuthToken());
            entity.setHttpStatus(r.getHttpStatus());

            // DB columns are NOT NULL DEFAULT 0
            entity.setPromptTokens(r.getPromptTokens() == null ? 0 : r.getPromptTokens());
            entity.setCompletionTokens(r.getCompletionTokens() == null ? 0 : r.getCompletionTokens());
            entity.setTotalTokens(r.getTotalTokens() == null ? 0 : r.getTotalTokens());

            entity.setParseStatus(r.getStatus() == null ? "UNSUPPORTED" : r.getStatus().name());
            entity.setParseNote(r.getNote());

            repository.save(entity);

            // log level based on status
            if (r.getStatus() == ParseResult.Status.OK) {
                log.info("Saved OK msgId={}, routeId={}, tokens={}/{}/{}",
                        msgId, r.getRouteId(), entity.getPromptTokens(), entity.getCompletionTokens(), entity.getTotalTokens());
            } else {
                log.warn("Saved {} msgId={}, note={}, routeId={}",
                        entity.getParseStatus(), msgId, entity.getParseNote(), r.getRouteId());
            }
            return true;

        } catch (DuplicateKeyException e) {
            log.warn("Duplicate msgId={}, skipped", msgId);
            return true;

        } catch (DataAccessException e) {
            log.error("DB error msgId={}, will retry", msgId, e);
            return false;

        } catch (Exception e) {
            // IMPORTANT: This is not DB; but still unexpected.
            // Best practice: save raw if you can, but if save fails, retry.
            log.error("Unhandled error msgId={}, will retry", msgId, e);
            return false;
        }
    }
}
```

---

## Why this is “best practice” for your case

* **Parsing is best-effort**. Don’t poison your consumer with infinite retries on “unknown format”.
* You keep **100% of raw data** (`body`) so you can:

    * write a new parser later
    * backfill tokens
    * debug production issues
* `parse_status/parse_note` lets you quickly query:

    * “show me all UNSUPPORTED”
    * “show me all ERROR 404”
    * “show me SSE with no usage”

---

If you tell me whether you’re using **JPA** or **MyBatis** in `ConsumeLogRepository`, I can also give the exact repository mapping updates (so `parse_status/parse_note/http_status` persist correctly).
