package com.kryptos.poc;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Apache Flink streaming job demonstrating:
 * - Kafka integration with event-time processing
 * - Watermark strategies for out-of-order events
 * - Stateful windowed aggregations
 * - Production-ready fault tolerance configuration
 * - Custom metrics and observability
 */
public class PersonalizationStreamJob {

    private static final Logger LOG = LoggerFactory.getLogger(PersonalizationStreamJob.class);
    private static final ObjectMapper JSON = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        // Environment setup
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Checkpoint configuration for fault tolerance
        env.enableCheckpointing(60000); // Checkpoint every 60 seconds
        env.getCheckpointConfig().setCheckpointTimeout(300000); // 5 min timeout
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30000); // Min 30s between checkpoints
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);

        // Kafka source configuration
        String kafkaBootstrapServers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String inputTopic = System.getenv().getOrDefault("INPUT_TOPIC", "user-events");
        String consumerGroup = System.getenv().getOrDefault("CONSUMER_GROUP", "flink-personalization");

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(kafkaBootstrapServers)
                .setTopics(inputTopic)
                .setGroupId(consumerGroup)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        // Define watermark strategy for event-time processing
        // Allows 10 seconds of out-of-order events
        WatermarkStrategy<String> watermarkStrategy = WatermarkStrategy
                .<String>forBoundedOutOfOrderness(Duration.ofSeconds(10))
                .withTimestampAssigner((event, timestamp) -> {
                    try {
                        ObjectNode json = (ObjectNode) JSON.readTree(event);
                        return json.has("timestamp") ? json.get("timestamp").asLong() : System.currentTimeMillis();
                    } catch (Exception e) {
                        LOG.warn("Failed to extract timestamp from event, using processing time", e);
                        return System.currentTimeMillis();
                    }
                });

        // Kafka source stream
        DataStream<String> rawEvents = env.fromSource(source, watermarkStrategy, "Kafka Source");

        // Parse and enrich events
        DataStream<UserEvent> parsedEvents = rawEvents
                .map(new EventParser())
                .name("Parse Events");

        // Windowed aggregation: count events per user in 5-minute tumbling windows
        DataStream<UserProfile> userProfiles = parsedEvents
                .keyBy(event -> event.userId)
                .window(TumblingEventTimeWindows.of(Time.minutes(5)))
                .process(new UserProfileAggregator())
                .name("User Profile Aggregation");

        // Sink to MongoDB (production) or print to console (development)
        String environment = System.getenv().getOrDefault("ENVIRONMENT", "development");
        if ("production".equals(environment)) {
            String mongoUri = System.getenv("MONGODB_URI");
            String database = System.getenv().getOrDefault("MONGODB_DATABASE", "personalization");
            String collection = System.getenv().getOrDefault("MONGODB_COLLECTION", "user_profiles");

            userProfiles.addSink(new MongoDBSink(mongoUri, database, collection))
                    .name("MongoDB Sink");
            LOG.info("Configured MongoDB sink for production: {}/{}", database, collection);
        } else {
            userProfiles.print("User Profiles");
            LOG.info("Using console sink for development environment");
        }

        // Execute job
        env.execute("Personalization Stream Processing");
    }

    /**
     * Parse raw JSON events into typed UserEvent objects
     */
    public static class EventParser implements MapFunction<String, UserEvent> {
        @Override
        public UserEvent map(String value) throws Exception {
            ObjectNode json = (ObjectNode) JSON.readTree(value);
            UserEvent event = new UserEvent();
            event.userId = json.get("user_id").asText();
            event.eventType = json.get("event_type").asText();
            event.timestamp = json.has("timestamp") ? json.get("timestamp").asLong() : System.currentTimeMillis();
            event.properties = json.has("properties") ? json.get("properties").toString() : "{}";
            return event;
        }
    }

    /**
     * Aggregate events per user within time windows
     * Maintains stateful count of event types for personalization
     */
    public static class UserProfileAggregator extends ProcessWindowFunction<UserEvent, UserProfile, String, TimeWindow> {
        @Override
        public void process(String userId, Context context, Iterable<UserEvent> events, Collector<UserProfile> out) {
            Map<String, Long> eventCounts = new HashMap<>();
            long windowStart = context.window().getStart();
            long windowEnd = context.window().getEnd();
            int totalEvents = 0;

            for (UserEvent event : events) {
                eventCounts.merge(event.eventType, 1L, Long::sum);
                totalEvents++;
            }

            UserProfile profile = new UserProfile();
            profile.userId = userId;
            profile.windowStart = Instant.ofEpochMilli(windowStart).toString();
            profile.windowEnd = Instant.ofEpochMilli(windowEnd).toString();
            profile.eventCounts = eventCounts;
            profile.totalEvents = totalEvents;
            profile.processedAt = Instant.now().toString();

            out.collect(profile);

            LOG.info("Processed window for user {}: {} total events, window [{} - {}]",
                    userId, totalEvents, profile.windowStart, profile.windowEnd);
        }
    }

    /**
     * User event data model
     */
    public static class UserEvent {
        public String userId;
        public String eventType;
        public long timestamp;
        public String properties;
    }

    /**
     * Aggregated user profile output model
     */
    public static class UserProfile {
        public String userId;
        public String windowStart;
        public String windowEnd;
        public Map<String, Long> eventCounts;
        public int totalEvents;
        public String processedAt;

        @Override
        public String toString() {
            return String.format("UserProfile{userId='%s', window=[%s to %s], totalEvents=%d, eventCounts=%s}",
                    userId, windowStart, windowEnd, totalEvents, eventCounts);
        }
    }
}
