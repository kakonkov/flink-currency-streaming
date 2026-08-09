package com.konkov.streaming;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.konkov.streaming.function.CurrencyConversionFunction;
import com.konkov.streaming.model.AccountTransactionMetrics;
import com.konkov.streaming.model.ConvertedTransaction;
import com.konkov.streaming.model.ExchangeRate;
import com.konkov.streaming.model.Transaction;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;

import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.RestartStrategyOptions;

import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;

import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;

import org.apache.flink.util.Collector;

import java.time.Duration;

public class StreamingApplication {

    public static void main(String[] args) throws Exception {

        /*
         * ============================================================
         * 1. FLINK ENVIRONMENT
         * ============================================================
         */

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        /*
         * ============================================================
         * 2. CHECKPOINTING
         * ============================================================
         */

        // Создаём checkpoint каждые 10 секунд
        env.enableCheckpointing(10_000);

        // Одновременно выполняется максимум один checkpoint
        env.getCheckpointConfig()
                .setMaxConcurrentCheckpoints(1);

        // Минимальная пауза между checkpoint'ами
        env.getCheckpointConfig()
                .setMinPauseBetweenCheckpoints(5_000);

        // Если checkpoint выполняется дольше минуты,
        // считаем его неуспешным
        env.getCheckpointConfig()
                .setCheckpointTimeout(60_000);

        // Сохраняем externalized checkpoint
        // даже после отмены job
        env.getCheckpointConfig()
                .setExternalizedCheckpointRetention(
                        ExternalizedCheckpointRetention
                                .RETAIN_ON_CANCELLATION
                );

        /*
         * ============================================================
         * 3. CHECKPOINT STORAGE + RESTART STRATEGY
         * ============================================================
         */

        Configuration config = new Configuration();

        // Храним checkpoints в filesystem
        config.set(
                CheckpointingOptions.CHECKPOINT_STORAGE,
                "filesystem"
        );

        // Путь для checkpoint'ов
        config.set(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY,
                "file:///D:/Projects/flink-currency-streaming/checkpoints"
        );

        // Restart strategy = fixed delay
        config.set(
                RestartStrategyOptions.RESTART_STRATEGY,
                "fixed-delay"
        );

        // Максимум 3 рестарта
        config.set(
                RestartStrategyOptions
                        .RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS,
                3
        );

        // Пауза между рестартами = 5 секунд
        config.set(
                RestartStrategyOptions
                        .RESTART_STRATEGY_FIXED_DELAY_DELAY,
                Duration.ofSeconds(5)
        );

        env.configure(config);

        ObjectMapper objectMapper =
                new ObjectMapper();

        /*
         * ============================================================
         * 4. TRANSACTIONS KAFKA SOURCE
         * ============================================================
         */

        KafkaSource<String> transactionSource =
                KafkaSource.<String>builder()
                        .setBootstrapServers("localhost:9092")
                        .setTopics("transactions")
                        .setGroupId("flink-currency-converter")
                        .setStartingOffsets(
                                OffsetsInitializer.earliest()
                        )
                        .setValueOnlyDeserializer(
                                new SimpleStringSchema()
                        )
                        .build();

        DataStream<String> transactionJson =
                env.fromSource(
                        transactionSource,
                        WatermarkStrategy.noWatermarks(),
                        "Kafka Transactions Source"
                );

        /*
         * JSON -> Transaction
         */
        DataStream<Transaction> transactions =
                transactionJson.map(
                        new MapFunction<String, Transaction>() {

                            @Override
                            public Transaction map(
                                    String json
                            ) throws Exception {

                                return objectMapper.readValue(
                                        json,
                                        Transaction.class
                                );
                            }
                        }
                );

        /*
         * ============================================================
         * 5. EXCHANGE RATE KAFKA SOURCE
         * ============================================================
         */

        KafkaSource<String> exchangeRateSource =
                KafkaSource.<String>builder()
                        .setBootstrapServers("localhost:9092")
                        .setTopics("exchange-rates")
                        .setGroupId(
                                "flink-exchange-rate-consumer"
                        )
                        .setStartingOffsets(
                                OffsetsInitializer.earliest()
                        )
                        .setValueOnlyDeserializer(
                                new SimpleStringSchema()
                        )
                        .build();

        DataStream<String> exchangeRateJson =
                env.fromSource(
                        exchangeRateSource,
                        WatermarkStrategy.noWatermarks(),
                        "Kafka Exchange Rate Source"
                );

        /*
         * JSON -> ExchangeRate
         */
        DataStream<ExchangeRate> exchangeRates =
                exchangeRateJson.map(
                        new MapFunction<String, ExchangeRate>() {

                            @Override
                            public ExchangeRate map(
                                    String json
                            ) throws Exception {

                                return objectMapper.readValue(
                                        json,
                                        ExchangeRate.class
                                );
                            }
                        }
                );

        /*
         * ============================================================
         * 6. BROADCAST STATE
         * ============================================================
         */

        MapStateDescriptor<String, ExchangeRate>
                exchangeRateStateDescriptor =
                new MapStateDescriptor<>(
                        "exchange-rates-state",
                        Types.STRING,
                        Types.POJO(
                                ExchangeRate.class
                        )
                );

        BroadcastStream<ExchangeRate>
                broadcastExchangeRates =
                exchangeRates.broadcast(
                        exchangeRateStateDescriptor
                );

        /*
         * ============================================================
         * 7. KEY TRANSACTIONS
         * ============================================================
         */

        KeyedStream<Transaction, String>
                keyedTransactions =
                transactions.keyBy(
                        Transaction::getAccountId
                );

        /*
         * ============================================================
         * 8. CURRENCY CONVERSION
         * ============================================================
         *
         * Для controlled fault-tolerance теста parallelism = 1.
         *
         * Иначе каждый parallel subtask имеет собственный
         * operator state и каждый может отдельно инициировать failure.
         */

        DataStream<ConvertedTransaction>
                convertedTransactions =
                keyedTransactions
                        .connect(
                                broadcastExchangeRates
                        )
                        .process(
                                new CurrencyConversionFunction(
                                        exchangeRateStateDescriptor
                                )
                        )
                        .setParallelism(1);

        /*
         * ============================================================
         * 9. EVENT TIME + WATERMARKS
         * ============================================================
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
                                                        transaction
                                                                .getTimestamp()
                                        )
                        );

        /*
         * ============================================================
         * 10. 5-MINUTE TUMBLING WINDOW
         * ============================================================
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

                                        AccountTransactionMetrics result =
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

                                        out.collect(result);
                                    }
                                }
                        );

        /*
         * ============================================================
         * 11. CONVERTED TRANSACTION -> JSON
         * ============================================================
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
         * ============================================================
         * 12. METRICS -> JSON
         * ============================================================
         */

        DataStream<String> metricsJson =
                metrics.map(
                        new MapFunction<
                                AccountTransactionMetrics,
                                String>() {

                            @Override
                            public String map(
                                    AccountTransactionMetrics metrics
                            ) throws Exception {

                                return objectMapper
                                        .writeValueAsString(
                                                metrics
                                        );
                            }
                        }
                );

        /*
         * ============================================================
         * 13. CONVERTED TRANSACTION KAFKA SINK
         * ============================================================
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

        /*
         * ============================================================
         * 14. METRICS KAFKA SINK
         * ============================================================
         */

        KafkaSink<String> metricsSink =
                KafkaSink.<String>builder()
                        .setBootstrapServers(
                                "localhost:9092"
                        )
                        .setRecordSerializer(
                                KafkaRecordSerializationSchema
                                        .builder()
                                        .setTopic(
                                                "transaction-metrics"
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

        /*
         * ============================================================
         * 15. OUTPUTS
         * ============================================================
         */

        // Для отладки
        convertedTransactions.print();

        // Оконная агрегация
        metrics.print();

        // Converted transactions -> Kafka
        convertedJson.sinkTo(
                convertedTransactionSink
        );

        // Window metrics -> Kafka
        metricsJson.sinkTo(
                metricsSink
        );

        /*
         * ============================================================
         * 16. START FLINK JOB
         * ============================================================
         */

        env.execute(
                "Kafka Currency Conversion Job"
        );
    }
}