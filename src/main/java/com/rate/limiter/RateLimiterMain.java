package com.rate.limiter;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rate.limiter.connector.DynamoDBConnector;
import com.rate.limiter.model.AggregatedCountEvent;
import com.rate.limiter.model.RuleKey;
import com.rate.limiter.util.RateLimiterUtil;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kinesis.FlinkKinesisConsumer;
import org.slf4j.Logger;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class RateLimiterMain {
    private static final Logger logger = org.slf4j.LoggerFactory.getLogger(RateLimiterMain.class);
    public static final String queueUrl = "https://sqs.us-west-2.amazonaws.com/444193133714/breachdetectionqueue"; // Replace with your SQS queue URL
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        Properties kinesisProps = new Properties();
        kinesisProps.setProperty("aws.region", "us-west-2");
        kinesisProps.setProperty("stream.initial.position", "LATEST");
        // Add other required properties

        String streamName = "rate-limiter-stream";

        // Source: Kinesis stream of JSON strings
        DataStream<String> jsonStream = env.addSource(
                new FlinkKinesisConsumer<>(streamName, new SimpleStringSchema(), kinesisProps)
        );

        DataStream<AggregatedCountEvent> events = jsonStream.flatMap((String value, org.apache.flink.util.Collector<AggregatedCountEvent> out) -> {
            ObjectMapper mapper = new ObjectMapper();
            AggregatedCountEvent[] arr = mapper.readValue(value, AggregatedCountEvent[].class);
            for (AggregatedCountEvent event : arr) {
                out.collect(event);
            }
        }).returns(AggregatedCountEvent.class);
        DataStream<Map<RuleKey, Integer>> ruleStream = env.addSource(new RuleFetcherSource()).setParallelism(1);

        MapStateDescriptor<RuleKey, Integer> ruleStateDesc =
                new MapStateDescriptor<>("rules", RuleKey.class, Integer.class);

        BroadcastStream<Map<RuleKey, Integer>> broadcastRules = ruleStream.broadcast(ruleStateDesc);

        events.connect(broadcastRules)
                .process(new RuleBroadcastProcessFunction(ruleStateDesc))
                .setParallelism(10)
                .print();

        env.execute("Rate Limiter Job");
        
//        AtomicReference<Map<RuleKey, Integer>> ruleMapRef = new AtomicReference<>(new ConcurrentHashMap<>());
//        RateLimiterUtil.refreshRules(ruleMapRef);
//        RateLimiterUtil.runScheduler(ruleMapRef);
//        events.map(new RuleEvaluator(ruleMapRef))
//                .setParallelism(10)
//                .print();

        env.execute("Rate Limiter Job");
    }
}
