package com.example;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;

public class KafkaProducerThread implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(KafkaProducerThread.class);

    private final String topic;
    private final ConcurrentLinkedQueue<String> messageQueue;
    private final KafkaProducer<String, String> producer;
    private final AtomicBoolean running = new AtomicBoolean(true);

    public KafkaProducerThread(String bootstrapServers, String topic, ConcurrentLinkedQueue<String> messageQueue) {
        this.topic = topic;
        this.messageQueue = messageQueue;
        this.producer = new KafkaProducer<>(buildProperties(bootstrapServers));
    }

    // Package-private for testing with a mock producer
    KafkaProducerThread(String topic, ConcurrentLinkedQueue<String> messageQueue, KafkaProducer<String, String> producer) {
        this.topic = topic;
        this.messageQueue = messageQueue;
        this.producer = producer;
    }

    @Override
    public void run() {
        log.info("KafkaProducerThread started, topic={}", topic);
        try {
            while (running.get() || !messageQueue.isEmpty()) {
                String message = messageQueue.poll();
                if (message != null) {
                    producer.send(new ProducerRecord<>(topic, message), (metadata, exception) -> {
                        if (exception != null) {
                            log.error("Failed to send message: {}", message, exception);
                        } else {
                            log.debug("Sent message to {}-{} offset={}", metadata.topic(), metadata.partition(), metadata.offset());
                        }
                    });
                } else {
                    Thread.sleep(10);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("KafkaProducerThread interrupted");
        } finally {
            producer.flush();
            producer.close();
            log.info("KafkaProducerThread stopped");
        }
    }

    public void enqueue(String message) {
        messageQueue.offer(message);
    }

    public void stop() {
        running.set(false);
    }

    private static Properties buildProperties(String bootstrapServers) {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("acks", "all");
        props.put("retries", 3);
        return props;
    }
}
