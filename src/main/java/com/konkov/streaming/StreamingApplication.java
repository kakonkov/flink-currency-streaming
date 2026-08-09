package com.konkov.streaming;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.konkov.streaming.model.ConvertedTransaction;
import com.konkov.streaming.model.Transaction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.base.DeliveryGuarantee;

public class StreamingApplication {

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setTopics("transactions")
                .setGroupId("flink-currency-converter")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> jsonTransactions =
                env.fromSource(
                        source,
                        WatermarkStrategy.noWatermarks(),
                        "Kafka Transactions Source"
                );

        ObjectMapper objectMapper = new ObjectMapper();

        DataStream<Transaction> transactions =
                jsonTransactions.map(new MapFunction<String, Transaction>() {
                    @Override
                    public Transaction map(String json) throws Exception {
                        return objectMapper.readValue(
                                json,
                                Transaction.class
                        );
                    }
                });

        DataStream<ConvertedTransaction> convertedTransactions =
                transactions.map(
                        new MapFunction<Transaction, ConvertedTransaction>() {
                            @Override
                            public ConvertedTransaction map(
                                    Transaction transaction
                            ) {

                                double exchangeRate = 0.134;

                                double convertedAmount =
                                        transaction.getAmount()
                                                * exchangeRate;

                                return new ConvertedTransaction(
                                        transaction.getTransactionId(),
                                        transaction.getAccountId(),
                                        transaction.getAmount(),
                                        transaction.getCurrency(),
                                        convertedAmount,
                                        "EUR",
                                        exchangeRate,
                                        transaction.getTimestamp()
                                );
                            }
                        }
                );

        KafkaSink<String> sink = KafkaSink.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic("converted-transactions")
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build()
                )
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        DataStream<String> convertedJson =
                convertedTransactions.map(
                        new MapFunction<ConvertedTransaction, String>() {
                            @Override
                            public String map(
                                    ConvertedTransaction transaction
                            ) throws Exception {
                                return objectMapper.writeValueAsString(transaction);
                            }
                        }
                );

        convertedTransactions.print();
        convertedJson.sinkTo(sink);

        env.execute("Kafka Currency Conversion Job");
    }
}