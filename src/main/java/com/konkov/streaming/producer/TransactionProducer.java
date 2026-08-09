package com.konkov.streaming.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.konkov.streaming.model.Transaction;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.UUID;

public class TransactionProducer {

    private static final String TOPIC = "transactions";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";

    public static void main(String[] args) throws Exception {

        Properties properties = new Properties();

        properties.put(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                BOOTSTRAP_SERVERS
        );

        properties.put(
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName()
        );

        properties.put(
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName()
        );

        KafkaProducer<String, String> producer =
                new KafkaProducer<>(properties);

        ObjectMapper objectMapper = new ObjectMapper();

        while (true) {

            Transaction transaction = generateTransaction();

            String json =
                    objectMapper.writeValueAsString(transaction);

            ProducerRecord<String, String> record =
                    new ProducerRecord<>(
                            TOPIC,
                            transaction.getAccountId(),
                            json
                    );

            producer.send(record);

            System.out.println("Sent: " + json);

            Thread.sleep(1000);
        }
    }

    private static Transaction generateTransaction() {

        String transactionId =
                UUID.randomUUID().toString();

        String accountId =
                "acc-" + (int) (Math.random() * 10 + 1);

        double amount =
                Math.round((100 + Math.random() * 4900) * 100.0) / 100.0;

        String currency = "DKK";

        return new Transaction(
                transactionId,
                accountId,
                amount,
                currency,
                System.currentTimeMillis()
        );
    }
}