package com.example;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.streams.integration.utils.EmbeddedKafkaCluster;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ConcurrentLinkedQueue;

import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaProducerThreadEmbeddedTest {

    private static final String TOPIC = "test-topic";
    private static final EmbeddedKafkaCluster kafka = new EmbeddedKafkaCluster(1);

    @BeforeAll
    static void startKafka() throws Exception {
        kafka.start();
    }

    @AfterAll
    static void stopKafka() {
        kafka.stop();
    }

    private KafkaProducerThread producerThread;
    private Thread thread;

    @BeforeEach
    void setUp() {
        producerThread = new KafkaProducerThread(kafka.bootstrapServers(), TOPIC, new ConcurrentLinkedQueue<>());
        thread = new Thread(producerThread);
        thread.setDaemon(true);
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        producerThread.stop();
        thread.join(5_000);
    }

    @Test
    void messagesEnqueuedBeforeStartAreDelivered() throws InterruptedException {
        producerThread.enqueue("hello");
        producerThread.enqueue("world");

        thread.start();
        producerThread.stop();
        thread.join(10_000);

        List<String> received = consume(2);
        assertTrue(received.contains("hello"), "Expected 'hello' in: " + received);
        assertTrue(received.contains("world"), "Expected 'world' in: " + received);
    }

    @Test
    void messagesEnqueuedAfterStartAreDelivered() throws InterruptedException {
        thread.start();

        producerThread.enqueue("message-1");
        producerThread.enqueue("message-2");
        producerThread.enqueue("message-3");

        Thread.sleep(500);
        producerThread.stop();
        thread.join(10_000);

        List<String> received = consume(3);
        assertTrue(received.contains("message-1"), "Expected 'message-1' in: " + received);
        assertTrue(received.contains("message-2"), "Expected 'message-2' in: " + received);
        assertTrue(received.contains("message-3"), "Expected 'message-3' in: " + received);
    }

    private List<String> consume(int expected) {
        Properties props = new Properties();
        props.put("bootstrap.servers", kafka.bootstrapServers());
        props.put("group.id", "test-consumer-" + System.nanoTime());
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        props.put("auto.offset.reset", "earliest");

        List<String> results = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(TOPIC));
            long deadline = System.currentTimeMillis() + 15_000;
            while (results.size() < expected && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                records.forEach(r -> results.add(r.value()));
            }
        }
        return results;
    }
}
