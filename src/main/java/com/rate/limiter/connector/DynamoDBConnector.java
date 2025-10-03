package com.rate.limiter.connector;

import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;

public class DynamoDBConnector {
    public static DynamoDbClient createClient() {
        return DynamoDbClient.builder()
                .region(Region.US_WEST_2) // Set your region
                .build();
    }
}