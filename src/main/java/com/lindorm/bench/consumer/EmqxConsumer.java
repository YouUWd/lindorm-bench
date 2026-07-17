package com.lindorm.bench.consumer;

import com.lindorm.bench.pipeline.IngestionPipeline;
import com.lindorm.bench.spi.MqttMessageConsumer;
import org.eclipse.paho.client.mqttv3.*;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.Semaphore;

@Component
@ConditionalOnProperty(name = "app.consumer.type", havingValue = "emqx")
public class EmqxConsumer implements MqttMessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(EmqxConsumer.class);

    private final String brokerUrl;
    private final String clientId;
    private final String topic;
    private final String username;
    private final String password;
    private final IngestionPipeline pipeline;
    
    // Limit concurrent virtual threads to prevent OOM under high MQTT throughput
    private final Semaphore concurrencyLimit = new Semaphore(1000);
    
    private MqttClient mqttClient;

    public EmqxConsumer(
            @Value("${app.mqtt.broker-url}") String brokerUrl,
            @Value("${app.mqtt.client-id}") String clientId,
            @Value("${app.mqtt.topic}") String topic,
            @Value("${app.mqtt.username}") String username,
            @Value("${app.mqtt.password}") String password,
            IngestionPipeline pipeline) {
        this.brokerUrl = brokerUrl;
        this.clientId = clientId;
        this.topic = topic;
        this.username = username;
        this.password = password;
        this.pipeline = pipeline;
    }

    @Override
    public void start() {
        try {
            mqttClient = new MqttClient(brokerUrl, clientId, new MemoryPersistence());
            MqttConnectOptions options = new MqttConnectOptions();
            options.setUserName(username);
            options.setPassword(password.toCharArray());
            options.setAutomaticReconnect(true);
            options.setCleanSession(true);

            mqttClient.setCallback(new MqttCallback() {
                @Override
                public void connectionLost(Throwable cause) {
                    log.warn("Lost connection to EMQX broker", cause);
                }

                @Override
                public void messageArrived(String topic, MqttMessage message) {
                    String payload = new String(message.getPayload(), StandardCharsets.UTF_8);
                    
                    // Launch a virtual thread to process the payload immediately
                    // This ensures the MQTT IO thread is never blocked
                    Thread.ofVirtual().start(() -> {
                        try {
                            concurrencyLimit.acquire();
                            try {
                                // Some payloads from MQTT might need the extraction logic if they contain noise,
                                // but usually MQTT payloads are pure JSON. The pipeline will handle it.
                                int startIdx = payload.indexOf('{');
                                int endIdx = payload.lastIndexOf('}');
                                if (startIdx >= 0 && endIdx > startIdx) {
                                    String jsonPart = payload.substring(startIdx, endIdx + 1);
                                    String[] jsonPayloads = jsonPart.replace("}{", "}|||{").split("\\|\\|\\|");
                                    for (String jp : jsonPayloads) {
                                        pipeline.processPayload(jp);
                                    }
                                }
                            } finally {
                                concurrencyLimit.release();
                            }
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                        } catch (Exception e) {
                            log.error("Failed to process MQTT payload: {}", payload, e);
                        }
                    });
                }

                @Override
                public void deliveryComplete(IMqttDeliveryToken token) {
                }
            });

            log.info("Connecting to EMQX broker at {}", brokerUrl);
            mqttClient.connect(options);
            mqttClient.subscribe(topic);
            log.info("Successfully connected and subscribed to topic: {}", topic);

        } catch (MqttException e) {
            log.error("Failed to start EmqxConsumer", e);
            throw new RuntimeException("Failed to start MQTT Consumer", e);
        }
    }

    @Override
    public void stop() {
        if (mqttClient != null && mqttClient.isConnected()) {
            try {
                mqttClient.disconnect();
                mqttClient.close();
                log.info("Disconnected from EMQX broker");
            } catch (MqttException e) {
                log.error("Error while disconnecting from EMQX", e);
            }
        }
    }
}
