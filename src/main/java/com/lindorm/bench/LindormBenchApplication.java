package com.lindorm.bench;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan("com.lindorm.bench.config")
public class LindormBenchApplication {
    public static void main(String[] args) {
        SpringApplication.run(LindormBenchApplication.class, args);
    }
}
