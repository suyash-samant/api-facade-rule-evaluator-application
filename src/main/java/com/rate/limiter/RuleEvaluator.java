package com.rate.limiter;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rate.limiter.model.AggregatedCountEvent;
import com.rate.limiter.model.RuleKey;
import com.rate.limiter.util.RateLimiterUtil;
import org.apache.flink.api.common.functions.MapFunction;
import org.slf4j.Logger;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static com.rate.limiter.RateLimiterMain.queueUrl;
import static com.rate.limiter.util.RateLimiterUtil.refreshRules;

public class RuleEvaluator implements MapFunction<AggregatedCountEvent, String> {
    private final AtomicReference<Map<RuleKey, Integer>> ruleMapRef;

    public RuleEvaluator(AtomicReference<Map<RuleKey, Integer>> ruleMapRef) {
        this.ruleMapRef = ruleMapRef;
    }

    private static final Logger logger = org.slf4j.LoggerFactory.getLogger(RuleEvaluator.class);

    @Override
    public String map(AggregatedCountEvent record) throws JsonProcessingException {
        try {
            logger.info("Evaluating record: {}", record);
            logger.info("Current thread is : " + Thread.currentThread().getName() + " .........");

//            RuleKey matchedKey = 
//                    getMostSpecificMatchingKey(record, ruleMap);
//            if (matchedKey == null) {
//                logger.warn("No matching rule found for record: {}", record);
//                return "No matching rule for: " + record;
//            }
//            int threshold = ruleMap.get(matchedKey);
//            int count = Math.toIntExact(record.getCount());
//            if (count > threshold) {
//                logger.warn("BREACH DETECTED | Rule: {} | Threshold: {} | Actual: {}", matchedKey, threshold, count);
//                return "BREACH DETECTED: " + record + " | Rule: " + matchedKey + " | Threshold: " + threshold;
//            } else {
//                logger.info("OK | Rule: {} | Threshold: {} | Actual: {}", matchedKey, threshold, count);
//                return "OK: " + record + " | Rule: " + matchedKey + " | Threshold: " + threshold;
            SqsClient sqsClient = SqsClient.builder().build(); // Create inside method
            logger.info("SQS Client is created");
            Map<RuleKey, Integer> ruleMap = RateLimiterUtil.GLOBAL_RULE_MAP;
            logger.info("rule map is: {}" , ruleMap);
            RuleKey[] keysToTry = {
                    new RuleKey(record.getClientId(), record.getTenantId()),
                    new RuleKey("*", record.getTenantId()),
                    new RuleKey(record.getClientId(), "*"),
                    new RuleKey("*", "*")
            };
            logger.info("rule keys to try are: ");
            for (RuleKey key : keysToTry) {
                Integer threshold = ruleMap.get(key);
                logger.info("rule threshold is: {}" , threshold);
                if (threshold != null) {
                    int count = Math.toIntExact(record.getCount());
                    if (count > threshold) {
                        Map<String, Object> payload = new HashMap<>();
                        payload.put("record", record);
                        payload.put("rule", key);
                        payload.put("threshold", threshold);
                        String jsonPayload = new ObjectMapper().writeValueAsString(payload);
                        // Send to SQS
                        logger.info("Sending message to sqs: {}", jsonPayload);
                        sqsClient.sendMessage(SendMessageRequest.builder()
                                .queueUrl(queueUrl)
                                .messageBody(jsonPayload)
                                .build());
                        return "BREACH DETECTED: " + record + " | Rule: " + key + " | Threshold: " + threshold;
                    } else {
                        logger.info("Limit not reached till threshold for record: " + record + " | Rule: " + key + " | Threshold: " + threshold);
                        return "OK: " + record + " | Rule: " + key + " | Threshold: " + threshold;
                    }
                }
                else {
                    logger.info("Limit not reached till threshold for record: " + record);
                }
            }
            sqsClient.close();
            return "No matching rule for: " + record;
        }
        catch (Exception e) {
            logger.info("ExceptionOccurred: ");
            logger.error("Exception occurred while processing record: ", e);
            logger.error(e.getMessage());
        }
        return "";
    }
}
