package com.konkov.streaming.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.konkov.streaming.model.ExchangeRate;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.Random;

public class ExchangeRateProducer {

    private static final String TOPIC = "exchange-rates";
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
        Random random = new Random();

        while (true) {

            double rate =
                    Math.round(
                            (0.132 + random.nextDouble() * 0.004)
                                    * 10000.0
                    ) / 10000.0;

            ExchangeRate exchangeRate =
                    new ExchangeRate(
                            "DKK",
                            "EUR",
                            rate,
                            System.currentTimeMillis()
                    );

            String json =
                    objectMapper.writeValueAsString(exchangeRate);

            ProducerRecord<String, String> record =
                    new ProducerRecord<>(
                            TOPIC,
                            "DKK-EUR",
                            json
                    );

            producer.send(record);

            System.out.println("Rate updated: " + json);

            Thread.sleep(5000);
        }
    }
}
