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
import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class ConsumeLogService {
    private final ApisixLogParser parser;
    private final ConsumeLogRepository repository;

    public boolean handle(MessageExt message) {
        String msgId = message.getMsgId();
        String rawBody = new String(message.getBody(), StandardCharsets.UTF_8);

        try {
            List<ParseResult> results = parser.parseMany(rawBody);

            for (ParseResult r : results) {
                MqConsumeLog entity = new MqConsumeLog();
                entity.setMsgId(msgId);
                entity.setRecordIndex(r.getRecordIndex() == null ? 0 : r.getRecordIndex());

                entity.setTopic(message.getTopic());
                entity.setTags(message.getTags());
                entity.setMessageKeys(message.getKeys());

                entity.setBody(rawBody);

                entity.setRouteId(r.getRouteId());
                entity.setMaasAuthToken(r.getMaasAuthToken());
                entity.setHttpStatus(r.getHttpStatus());

                entity.setPromptTokens(r.getPromptTokens() == null ? 0 : r.getPromptTokens());
                entity.setCompletionTokens(r.getCompletionTokens() == null ? 0 : r.getCompletionTokens());
                entity.setTotalTokens(r.getTotalTokens() == null ? 0 : r.getTotalTokens());

                String status = (r.getStatus() == null) ? ParseResult.Status.UNSUPPORTED.name() : r.getStatus().name();
                entity.setParseStatus(status);
                entity.setParseNote(r.getNote());

                try {
                    repository.save(entity);
                } catch (DuplicateKeyException dup) {
                    log.warn("Duplicate (msgId={}, recordIndex={}) skipped", msgId, entity.getRecordIndex());
                }

                if (ParseResult.Status.OK.name().equals(status)) {
                    log.info("Saved OK msgId={}, idx={}, routeId={}, tokens={}/{}/{}",
                            msgId, entity.getRecordIndex(), r.getRouteId(),
                            entity.getPromptTokens(), entity.getCompletionTokens(), entity.getTotalTokens());
                } else {
                    log.warn("Saved {} msgId={}, idx={}, note={}, routeId={}",
                            status, msgId, entity.getRecordIndex(), entity.getParseNote(), r.getRouteId());
                }
            }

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