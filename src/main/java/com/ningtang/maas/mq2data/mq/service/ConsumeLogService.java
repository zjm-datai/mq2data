package com.ningtang.maas.mq2data.mq.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import com.ningtang.maas.mq2data.model.MqConsumeLog;
import com.ningtang.maas.mq2data.mq.parser.ApisixLogParser;
import com.ningtang.maas.mq2data.mq.parser.ParsedConsumeLog;
import com.ningtang.maas.mq2data.repository.ConsumeLogRepository;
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
            ParsedConsumeLog parsed = parser.parse(body);

            MqConsumeLog entity = new MqConsumeLog();
            entity.setMsgId(msgId);
            entity.setTopic(message.getTopic());
            entity.setTags(message.getTags());
            entity.setMessageKeys(message.getKeys());
            entity.setBody(body);

            entity.setRouteId(parsed.getRouteId());
            entity.setPromptTokens(parsed.getPromptTokens());
            entity.setCompletionTokens(parsed.getCompletionTokens());
            entity.setTotalTokens(parsed.getTotalTokens());
            entity.setMassAuthToken(parsed.getMaasAuthTokens());

            repository.save(entity);

            log.info("Saved msgId={}, topic={}, tags={}", msgId, message.getTopic(), message.getTags());
            return true;

        } catch (DuplicateKeyException e) {
            log.warn("Duplicate msgId={}, skipped", msgId);
            return true;
        } catch (DataAccessException e) {
            log.error("DB error msgId={}, will retry", msgId, e);
            return false;
        } catch (Exception e) {
            log.error("Unhandled error msgId={}, will retry", msgId, e);
            return false;
        }
    }
}
