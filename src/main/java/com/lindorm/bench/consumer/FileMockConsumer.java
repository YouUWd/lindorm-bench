package com.lindorm.bench.consumer;

import com.lindorm.bench.pipeline.IngestionPipeline;
import com.lindorm.bench.spi.MqttMessageConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;

@Component
@ConditionalOnProperty(name = "app.consumer.type", havingValue = "mock", matchIfMissing = true)
public class FileMockConsumer implements MqttMessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(FileMockConsumer.class);

    private final String filePath;
    private final IngestionPipeline pipeline;
    private final org.springframework.context.ConfigurableApplicationContext context;
    private final Thread workerThread;
    private volatile boolean running = false;

    public FileMockConsumer(@Value("${app.mock-file-path}") String filePath, 
                            IngestionPipeline pipeline,
                            org.springframework.context.ConfigurableApplicationContext context) {
        this.filePath = filePath;
        this.pipeline = pipeline;
        this.context = context;
        this.workerThread = Thread.ofVirtual().name("FileMockConsumerThread").unstarted(this::consumeFile);
    }

    @Override
    public void start() {
        this.running = true;
        this.workerThread.start();
        log.info("Started FileMockConsumer, reading from: {}", filePath);
    }

    @Override
    public void stop() {
        this.running = false;
        try {
            this.workerThread.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void consumeFile() {
        long startTime = System.currentTimeMillis();
        int count = 0;
        
        try (BufferedReader reader = new BufferedReader(new FileReader(filePath))) {
            String line;
            int linesRead = 0;
            int validLines = 0;
            while (running && (line = reader.readLine()) != null) {
                linesRead++;
                if (!line.contains("MQTT Call")) {
                    continue;
                }
                validLines++;
                int startIdx = line.indexOf('{');
                int endIdx = line.lastIndexOf('}');
                
                if (startIdx >= 0 && endIdx > startIdx) {
                    String jsonPart = line.substring(startIdx, endIdx + 1);
                    // Split by "}{" if multiple JSON objects are in one line
                    String[] payloads = jsonPart.replace("}{", "}|||{").split("\\|\\|\\|");
                    
                    for (String payload : payloads) {
                        pipeline.processPayload(payload);
                        count++;
                    }
                }
            }
            long duration = System.currentTimeMillis() - startTime;
            log.info("FileMockConsumer finished reading.");
            log.info(" - Total raw lines read from file: {}", linesRead);
            log.info(" - Total valid lines (containing 'MQTT Call'): {}", validLines);
            log.info(" - Total JSON payloads extracted (due to line splitting/粘包): {}", count);
            log.info(" - Total points sent to TSDB: {}", pipeline.getTsdbPointsCount());
            log.info(" - Total metric fields processed: {}", pipeline.getMetricFieldsCount());
            log.info(" - Total state fields processed: {}", pipeline.getStateFieldsCount());
            log.info(" - Total time taken: {} ms", duration);
        } catch (IOException e) {
            log.error("Failed to read mock file: {}", filePath, e);
        }
        
        long endTime = System.currentTimeMillis();
        log.info("FileMockConsumer finished reading. Processed {} payloads in {} ms", count, (endTime - startTime));
        
        // Gracefully close application context to trigger PreDestroy and shut down JVM
        log.info("Initiating graceful shutdown...");
        context.close();
    }
}
