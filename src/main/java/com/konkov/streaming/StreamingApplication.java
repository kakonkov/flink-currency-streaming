package com.konkov.streaming;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.konkov.streaming.model.ConvertedTransaction;
import com.konkov.streaming.model.ExchangeRate;
import com.konkov.streaming.model.Transaction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;

public class StreamingApplication {

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        ObjectMapper objectMapper = new ObjectMapper();

        // 1. Transactions Kafka Source
        KafkaSource<String> transactionSource = KafkaSource.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setTopics("transactions")
                .setGroupId("flink-currency-converter")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> transactionJson =
                env.fromSource(
                        transactionSource,
                        WatermarkStrategy.noWatermarks(),
                        "Kafka Transactions Source"
                );

        DataStream<Transaction> transactions =
                transactionJson.map(new MapFunction<String, Transaction>() {
                    @Override
                    public Transaction map(String json) throws Exception {
                        return objectMapper.readValue(
                                json,
                                Transaction.class
                        );
                    }
                });

        // 2. Exchange Rates Kafka Source
        KafkaSource<String> exchangeRateSource = KafkaSource.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setTopics("exchange-rates")
                .setGroupId("flink-exchange-rate-consumer")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> exchangeRateJson =
                env.fromSource(
                        exchangeRateSource,
                        WatermarkStrategy.noWatermarks(),
                        "Kafka Exchange Rate Source"
                );

        DataStream<ExchangeRate> exchangeRates =
                exchangeRateJson.map(new MapFunction<String, ExchangeRate>() {
                    @Override
                    public ExchangeRate map(String json) throws Exception {
                        return objectMapper.readValue(
                                json,
                                ExchangeRate.class
                        );
                    }
                });

        // 3. Broadcast State
        MapStateDescriptor<String, ExchangeRate> exchangeRateStateDescriptor =
                new MapStateDescriptor<>(
                        "exchange-rates-state",
                        Types.STRING,
                        Types.POJO(ExchangeRate.class)
                );

        BroadcastStream<ExchangeRate> broadcastExchangeRates =
                exchangeRates.broadcast(exchangeRateStateDescriptor);

        // 4. Main transaction stream
        KeyedStream<Transaction, String> keyedTransactions =
                transactions.keyBy(Transaction::getAccountId);

        // 5. Connect transactions with broadcast exchange rates
        DataStream<ConvertedTransaction> convertedTransactions =
                keyedTransactions
                        .connect(broadcastExchangeRates)
                        .process(
                                new KeyedBroadcastProcessFunction<
                                        String,
                                        Transaction,
                                        ExchangeRate,
                                        ConvertedTransaction>() {

                                    @Override
                                    public void processBroadcastElement(
                                            ExchangeRate exchangeRate,
                                            Context ctx,
                                            Collector<ConvertedTransaction> out
                                    ) throws Exception {

                                        String key =
                                                exchangeRate.getSourceCurrency()
                                                        + "-"
                                                        + exchangeRate.getTargetCurrency();

                                        ctx.getBroadcastState(
                                                exchangeRateStateDescriptor
                                        ).put(key, exchangeRate);

                                        System.out.println(
                                                "Exchange rate updated: "
                                                        + key
                                                        + " = "
                                                        + exchangeRate.getRate()
                                        );
                                    }

                                    @Override
                                    public void processElement(
                                            Transaction transaction,
                                            ReadOnlyContext ctx,
                                            Collector<ConvertedTransaction> out
                                    ) throws Exception {

                                        String key =
                                                transaction.getCurrency() + "-EUR";

                                        ExchangeRate exchangeRate =
                                                ctx.getBroadcastState(
                                                        exchangeRateStateDescriptor
                                                ).get(key);

                                        if (exchangeRate == null) {
                                            System.out.println(
                                                    "No exchange rate available for "
                                                            + key
                                                            + ". Transaction skipped: "
                                                            + transaction.getTransactionId()
                                            );
                                            return;
                                        }

                                        double convertedAmount =
                                                transaction.getAmount()
                                                        * exchangeRate.getRate();

                                        ConvertedTransaction convertedTransaction =
                                                new ConvertedTransaction(
                                                        transaction.getTransactionId(),
                                                        transaction.getAccountId(),
                                                        transaction.getAmount(),
                                                        transaction.getCurrency(),
                                                        convertedAmount,
                                                        exchangeRate.getTargetCurrency(),
                                                        exchangeRate.getRate(),
                                                        transaction.getTimestamp()
                                                );

                                        out.collect(convertedTransaction);
                                    }
                                }
                        );

        // 6. Convert result to JSON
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

        // 7. Kafka Sink
        KafkaSink<String> sink = KafkaSink.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic("converted-transactions")
                                .setValueSerializationSchema(
                                        new SimpleStringSchema()
                                )
                                .build()
                )
                .setDeliveryGuarantee(
                        DeliveryGuarantee.AT_LEAST_ONCE
                )
                .build();

        convertedTransactions.print();
        convertedJson.sinkTo(sink);

        env.execute("Kafka Currency Conversion Job");
    }
}