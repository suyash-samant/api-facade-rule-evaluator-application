package com.rate.limiter.util;

import com.rate.limiter.connector.DynamoDBConnector;
import com.rate.limiter.model.RuleKey;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class RateLimiterUtil {
    private static final org.slf4j.Logger logger = org.slf4j.LoggerFactory.getLogger(RateLimiterUtil.class);
    public static final ConcurrentHashMap<RuleKey, Integer> GLOBAL_RULE_MAP = new ConcurrentHashMap<>();

    private RateLimiterUtil() {
    }

    public static void refreshRules(AtomicReference<Map<RuleKey, Integer>> ruleMapRef) {
        Map<RuleKey, Integer> newMap = new ConcurrentHashMap<>();
        try (DynamoDbClient connector = DynamoDBConnector.createClient()) {
            logger.info("Fetching DynamoDB.");
            String tableName = "api-facade-rate-limit-rule";
            ScanRequest scanRequest = ScanRequest.builder().tableName(tableName).build();
            ScanResponse response = connector.scan(scanRequest);
            for (Map<String, AttributeValue> item : response.items()) {
                String clientId = item.get("clientId").s();
                String tenantId = item.get("tenantId").s();
                int count = Integer.parseInt(item.get("count").n());
                newMap.put(new RuleKey(clientId, tenantId), count);
            }
            logger.info("DynamoDB refreshed from DynamoDB." + newMap);
        }
        ruleMapRef.set(newMap);
        GLOBAL_RULE_MAP.clear();
        GLOBAL_RULE_MAP.putAll(newMap);
    }

    public static void runScheduler(AtomicReference<Map<RuleKey, Integer>> ruleMapRef) {
        java.util.concurrent.Executors.newSingleThreadScheduledExecutor().scheduleAtFixedRate(
                () -> refreshRules(ruleMapRef),
                0, 4, java.util.concurrent.TimeUnit.SECONDS
        );
    }
}
