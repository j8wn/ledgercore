package io.ledgercore;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@EnableScheduling
@SpringBootApplication
public class LedgerCore {
    public static void main(String[] args) {
        SpringApplication.run(LedgerCore.class, args);
    }
}
