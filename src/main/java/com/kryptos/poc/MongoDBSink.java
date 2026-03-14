package com.kryptos.poc;

import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

/**
 * MongoDB sink with connection pooling and fault-tolerant write operations
 * Implements RichSinkFunction for lifecycle management
 */
public class MongoDBSink extends RichSinkFunction<PersonalizationStreamJob.UserProfile> {

    private static final Logger LOG = LoggerFactory.getLogger(MongoDBSink.class);

    private final String connectionString;
    private final String databaseName;
    private final String collectionName;

    private transient MongoClient mongoClient;
    private transient MongoCollection<Document> collection;

    public MongoDBSink(String connectionString, String databaseName, String collectionName) {
        this.connectionString = connectionString;
        this.databaseName = databaseName;
        this.collectionName = collectionName;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        // Configure MongoDB client with connection pooling
        MongoClientSettings settings = MongoClientSettings.builder()
                .applyConnectionString(new com.mongodb.ConnectionString(connectionString))
                .applyToConnectionPoolSettings(builder ->
                        builder.maxSize(50)
                                .minSize(5)
                                .maxWaitTime(10, TimeUnit.SECONDS))
                .applyToSocketSettings(builder ->
                        builder.connectTimeout(5, TimeUnit.SECONDS)
                                .readTimeout(10, TimeUnit.SECONDS))
                .build();

        mongoClient = MongoClients.create(settings);
        MongoDatabase database = mongoClient.getDatabase(databaseName);
        collection = database.getCollection(collectionName);

        LOG.info("MongoDB connection established to {}/{}", databaseName, collectionName);
    }

    @Override
    public void invoke(PersonalizationStreamJob.UserProfile profile, Context context) throws Exception {
        try {
            Document doc = new Document()
                    .append("userId", profile.userId)
                    .append("windowStart", profile.windowStart)
                    .append("windowEnd", profile.windowEnd)
                    .append("eventCounts", profile.eventCounts)
                    .append("totalEvents", profile.totalEvents)
                    .append("processedAt", profile.processedAt);

            // Upsert pattern: replace if document with same userId and window exists
            Document filter = new Document()
                    .append("userId", profile.userId)
                    .append("windowStart", profile.windowStart);

            collection.replaceOne(filter, doc, new com.mongodb.client.model.ReplaceOptions().upsert(true));

            LOG.debug("Persisted user profile to MongoDB: userId={}, totalEvents={}",
                    profile.userId, profile.totalEvents);

        } catch (Exception e) {
            LOG.error("Failed to write user profile to MongoDB: userId={}", profile.userId, e);
            // In production: implement retry logic, dead-letter queue, or alerting
            throw e; // Propagate exception for Flink's fault-tolerance mechanism
        }
    }

    @Override
    public void close() throws Exception {
        if (mongoClient != null) {
            mongoClient.close();
            LOG.info("MongoDB connection closed");
        }
        super.close();
    }
}
