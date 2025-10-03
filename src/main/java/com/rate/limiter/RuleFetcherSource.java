// src/main/java/com/rate/limiter/RuleFetcherSource.java
package com.rate.limiter;

import com.rate.limiter.model.RuleKey;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;

import java.util.HashMap;
import java.util.Map;

public class RuleFetcherSource implements SourceFunction<Map<RuleKey, Integer>> {
    private static final Logger log = LoggerFactory.getLogger(RuleFetcherSource.class);
    private volatile boolean running = true;

    @Override
    public void run(SourceContext<Map<RuleKey, Integer>> ctx) throws Exception {
        DynamoDbClient dynamoDbClient = DynamoDbClient.builder().build();
        while (running) {
            ScanRequest scanRequest = ScanRequest.builder().tableName("api-facade-rate-limit-rule").build();
            ScanResponse scanResponse = dynamoDbClient.scan(scanRequest);
            Map<RuleKey, Integer> newMap = new HashMap<>();
            log.info("Fetched rules from DynamoDB: " + scanResponse.items().size());
            for (Map<String, AttributeValue> item : scanResponse.items()) {
                String clientId = item.get("clientId").s();
                String tenantId = item.get("tenantId").s();
                int threshold = Integer.parseInt(item.get("count").n());
                newMap.put(new RuleKey(clientId, tenantId), threshold);
            }
            ctx.collect(newMap);
            Thread.sleep(6000); // fetch every 60 seconds
        }
        dynamoDbClient.close();
    }

    @Override
    public void cancel() {
        running = false;
    }
}
