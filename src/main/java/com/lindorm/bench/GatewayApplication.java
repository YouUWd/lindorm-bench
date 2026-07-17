package com.lindorm.bench;

import com.lindorm.bench.spi.MqttMessageConsumer;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;

import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class GatewayApplication {

    public static void main(String[] args) {
        SpringApplication.run(GatewayApplication.class, args);
    }

    @Bean
    public CommandLineRunner run(ApplicationContext ctx, MqttMessageConsumer consumer) {
        return args -> {
            consumer.start();
            // Let the application run. Note: The mock consumer will read the file and stop on its own, 
            // but the application itself stays alive.
        };
    }
}
