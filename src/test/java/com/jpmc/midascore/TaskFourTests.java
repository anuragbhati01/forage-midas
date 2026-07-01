package com.jpmc.midascore;

import com.jpmc.midascore.component.DatabaseConduit;
import com.jpmc.midascore.entity.UserRecord;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

@SpringBootTest
@DirtiesContext
@EmbeddedKafka(partitions = 1, brokerProperties = {
        "listeners=PLAINTEXT://localhost:9092",
        "port=9092"
})
public class TaskFourTests {

    static final Logger logger = LoggerFactory.getLogger(TaskFourTests.class);

    @Autowired
    private KafkaProducer kafkaProducer;

    @Autowired
    private UserPopulator userPopulator;

    @Autowired
    private FileLoader fileLoader;

    @Autowired
    private DatabaseConduit databaseConduit;

    @Test
    void task_four_verifier() throws InterruptedException {

        userPopulator.populate();

        String[] transactionLines = fileLoader.loadStrings("/test_data/alskdjfh.fhdjsk");

        for (String transactionLine : transactionLines) {
            kafkaProducer.send(transactionLine);
        }

        Thread.sleep(2000);

        logger.info("----------------------------------------------------------");
        logger.info("Printing Wilbur's balance...");
        logger.info("----------------------------------------------------------");

        for (UserRecord user : databaseConduit.getAllUsers()) {
            if ("wilbur".equals(user.getName())) {
                System.out.println("=================================");
                System.out.println("Wilbur Balance = " + user.getBalance());
                System.out.println("Rounded Down = " + (int) user.getBalance());
                System.out.println("=================================");
            }
        }
    }
}