package com.konkov.streaming;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.konkov.streaming.model.AccountTransactionMetrics;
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
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;

import org.apache.flink.util.Collector;

import java.time.Duration;

public class StreamingApplication {

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        ObjectMapper objectMapper = new ObjectMapper();

        /*
         * 1. TRANSACTIONS SOURCE
         */
        KafkaSource<String> transactionSource =
                KafkaSource.<String>builder()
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
                transactionJson.map(
                        new MapFunction<String, Transaction>() {

                            @Override
                            public Transaction map(String json)
                                    throws Exception {

                                return objectMapper.readValue(
                                        json,
                                        Transaction.class
                                );
                            }
                        }
                );

        /*
         * 2. EXCHANGE RATE SOURCE
         */
        KafkaSource<String> exchangeRateSource =
                KafkaSource.<String>builder()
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
                exchangeRateJson.map(
                        new MapFunction<String, ExchangeRate>() {

                            @Override
                            public ExchangeRate map(String json)
                                    throws Exception {

                                return objectMapper.readValue(
                                        json,
                                        ExchangeRate.class
                                );
                            }
                        }
                );

        /*
         * 3. BROADCAST STATE
         */
        MapStateDescriptor<String, ExchangeRate>
                exchangeRateStateDescriptor =
                new MapStateDescriptor<>(
                        "exchange-rates-state",
                        Types.STRING,
                        Types.POJO(ExchangeRate.class)
                );

        BroadcastStream<ExchangeRate> broadcastExchangeRates =
                exchangeRates.broadcast(
                        exchangeRateStateDescriptor
                );

        /*
         * 4. KEY TRANSACTIONS BY ACCOUNT
         */
        KeyedStream<Transaction, String> keyedTransactions =
                transactions.keyBy(
                        Transaction::getAccountId
                );

        /*
         * 5. CONNECT TRANSACTIONS WITH EXCHANGE RATE STREAM
         */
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

                                        ctx
                                                .getBroadcastState(
                                                        exchangeRateStateDescriptor
                                                )
                                                .put(
                                                        key,
                                                        exchangeRate
                                                );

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
                                                transaction.getCurrency()
                                                        + "-EUR";

                                        ExchangeRate exchangeRate =
                                                ctx
                                                        .getBroadcastState(
                                                                exchangeRateStateDescriptor
                                                        )
                                                        .get(key);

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

                                        out.collect(
                                                convertedTransaction
                                        );
                                    }
                                }
                        );

        /*
         * 6. ASSIGN EVENT TIME + WATERMARKS
         *
         * Transaction timestamp is used as Event Time.
         * We allow events to arrive up to 5 seconds out of order.
         *
         * withIdleness prevents an idle Kafka partition
         * from blocking the global watermark.
         */
        DataStream<ConvertedTransaction>
                convertedTransactionsWithWatermarks =
                convertedTransactions
                        .assignTimestampsAndWatermarks(
                                WatermarkStrategy
                                        .<ConvertedTransaction>
                                                forBoundedOutOfOrderness(
                                                Duration.ofSeconds(5)
                                        )
                                        .withIdleness(
                                                Duration.ofMinutes(5)
                                        )
                                        .withTimestampAssigner(
                                                (
                                                        transaction,
                                                        recordTimestamp
                                                ) ->
                                                        transaction.getTimestamp()
                                        )
                        );

        /*
         * 7. 10-SECOND EVENT-TIME WINDOW
         *
         * Temporary 10 seconds for testing.
         * Later we will change this to 5 minutes.
         */
        DataStream<AccountTransactionMetrics> metrics =
                convertedTransactionsWithWatermarks
                        .keyBy(
                                ConvertedTransaction::getAccountId
                        )
                        .window(
                                TumblingEventTimeWindows.of(
                                        Duration.ofMinutes(5)
                                )
                        )
                        .process(
                                new ProcessWindowFunction<
                                        ConvertedTransaction,
                                        AccountTransactionMetrics,
                                        String,
                                        TimeWindow>() {

                                    @Override
                                    public void process(
                                            String accountId,
                                            Context context,
                                            Iterable<ConvertedTransaction> elements,
                                            Collector<AccountTransactionMetrics> out
                                    ) {

                                        long count = 0;
                                        double total = 0.0;

                                        for (
                                                ConvertedTransaction transaction :
                                                elements
                                        ) {
                                            count++;

                                            total +=
                                                    transaction
                                                            .getConvertedAmount();
                                        }

                                        double average =
                                                count == 0
                                                        ? 0.0
                                                        : total / count;

                                        AccountTransactionMetrics metrics =
                                                new AccountTransactionMetrics(
                                                        accountId,
                                                        context
                                                                .window()
                                                                .getStart(),
                                                        context
                                                                .window()
                                                                .getEnd(),
                                                        count,
                                                        total,
                                                        average
                                                );

                                        out.collect(metrics);
                                    }
                                }
                        );

        DataStream<String> metricsJson =
                metrics.map(
                        new MapFunction<AccountTransactionMetrics, String>() {
                            @Override
                            public String map(
                                    AccountTransactionMetrics metrics
                            ) throws Exception {
                                return objectMapper.writeValueAsString(metrics);
                            }
                        }
                );

        /*
         * 8. CONVERT CONVERTED TRANSACTION TO JSON
         */
        DataStream<String> convertedJson =
                convertedTransactions.map(
                        new MapFunction<
                                ConvertedTransaction,
                                String>() {

                            @Override
                            public String map(
                                    ConvertedTransaction transaction
                            ) throws Exception {

                                return objectMapper
                                        .writeValueAsString(
                                                transaction
                                        );
                            }
                        }
                );

        /*
         * 9. KAFKA SINK
         */
        KafkaSink<String> convertedTransactionSink =
                KafkaSink.<String>builder()
                        .setBootstrapServers(
                                "localhost:9092"
                        )
                        .setRecordSerializer(
                                KafkaRecordSerializationSchema
                                        .builder()
                                        .setTopic(
                                                "converted-transactions"
                                        )
                                        .setValueSerializationSchema(
                                                new SimpleStringSchema()
                                        )
                                        .build()
                        )
                        .setDeliveryGuarantee(
                                DeliveryGuarantee.AT_LEAST_ONCE
                        )
                        .build();

        KafkaSink<String> metricsSink =
                KafkaSink.<String>builder()
                        .setBootstrapServers("localhost:9092")
                        .setRecordSerializer(
                                KafkaRecordSerializationSchema.builder()
                                        .setTopic("transaction-metrics")
                                        .setValueSerializationSchema(
                                                new SimpleStringSchema()
                                        )
                                        .build()
                        )
                        .setDeliveryGuarantee(
                                DeliveryGuarantee.AT_LEAST_ONCE
                        )
                        .build();

        /*
         * 10. OUTPUTS
         */

        // Converted transactions -> console
        convertedTransactions.print();

        // Window metrics -> console
        metrics.print();

        // Converted transactions -> Kafka
        convertedJson.sinkTo(
                convertedTransactionSink
        );

        metricsJson.sinkTo(metricsSink);

        /*
         * 11. START FLINK JOB
         */
        env.execute(
                "Kafka Currency Conversion Job"
        );
    }
}