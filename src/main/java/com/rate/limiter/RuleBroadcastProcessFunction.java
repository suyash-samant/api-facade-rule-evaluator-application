// src/main/java/com/rate/limiter/RuleBroadcastProcessFunction.java
package com.rate.limiter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rate.limiter.model.AggregatedCountEvent;
import com.rate.limiter.model.RuleKey;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

import java.util.HashMap;
import java.util.Map;

import static com.rate.limiter.RateLimiterMain.queueUrl;

public class RuleBroadcastProcessFunction extends BroadcastProcessFunction<AggregatedCountEvent, Map<RuleKey, Integer>, String> {
    private static final Logger log = LoggerFactory.getLogger(RuleBroadcastProcessFunction.class);
    private final MapStateDescriptor<RuleKey, Integer> ruleStateDesc;

    public RuleBroadcastProcessFunction(MapStateDescriptor<RuleKey, Integer> ruleStateDesc) {
        this.ruleStateDesc = ruleStateDesc;
    }

    @Override
    public void processElement(AggregatedCountEvent event, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        ReadOnlyBroadcastState<RuleKey, Integer> rules = ctx.getBroadcastState(ruleStateDesc);
        RuleKey[] keysToTry = {
                new RuleKey(event.getClientId(), event.getTenantId()),
                new RuleKey("*", event.getTenantId()),
                new RuleKey(event.getClientId(), "*"),
                new RuleKey("*", "*")
        };
        for (RuleKey key : keysToTry) {
            Integer threshold = rules.get(key);
            if (threshold != null) {
                int count = Math.toIntExact(event.getCount());
                if (count > threshold) {
                    Map<String, Object> payload = new HashMap<>();
                    payload.put("record", event);
                    payload.put("rule", key);
                    payload.put("threshold", threshold);
                    String jsonPayload = new ObjectMapper().writeValueAsString(payload);
                    SqsClient sqsClient = SqsClient.builder().build();
                    sqsClient.sendMessage(SendMessageRequest.builder()
                            .queueUrl(queueUrl)
                            .messageBody(jsonPayload)
                            .build());
                    log.info("Sent message to Sqs Queue with payload {} " , jsonPayload);
                    sqsClient.close();
                    out.collect("BREACH DETECTED: " + event + " | Rule: " + key + " | Threshold: " + threshold);
                } else {
                    out.collect("OK: " + event + " | Rule: " + key + " | Threshold: " + threshold);
                }
                return;
            }
        } 
        out.collect("No matching rule for: " + event);
    }

    @Override
    public void processBroadcastElement(Map<RuleKey, Integer> newRules, Context ctx, Collector<String> out) throws Exception {
        for (Map.Entry<RuleKey, Integer> entry : newRules.entrySet()) {
            ctx.getBroadcastState(ruleStateDesc).put(entry.getKey(), entry.getValue());
        }
    }
}
