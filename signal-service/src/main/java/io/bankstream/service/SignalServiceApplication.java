package io.bankstream.service;

import io.bankstream.oracle.OracleSignalStore;
import javax.sql.DataSource;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties({KafkaSettings.class, GraphSettings.class})
public class SignalServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(SignalServiceApplication.class, args);
    }

    @Bean
    OracleSignalStore oracleSignalStore(DataSource dataSource) {
        return new OracleSignalStore(dataSource);
    }
}
