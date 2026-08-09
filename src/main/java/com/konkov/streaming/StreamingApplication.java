package com.konkov.streaming;

import com.fasterxml.jackson.databind.ObjectMapper;

import com.konkov.streaming.config.AppConfig;

import com.konkov.streaming.function.CurrencyConversionFunction;
import com.konkov.streaming.function.TransactionParserFunction;

import com.konkov.streaming.model.AccountTransactionMetrics;
import com.konkov.streaming.model.ConvertedTransaction;
import com.konkov.streaming.model.DeadLetterMessage;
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
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;

import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;

import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.Properties;

public class StreamingApplication {

    public static void main(String[] args) throws Exception {

        /*
         * ============================================================
         * 1. FLINK ENVIRONMENT
         * ============================================================
         */

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        env.setParallelism(1);

        /*
         * ============================================================
         * 2. CHECKPOINTING
         * ============================================================
         */

        env.enableCheckpointing(
                AppConfig.CHECKPOINT_INTERVAL_MS
        );

        env.getCheckpointConfig()
                .setMaxConcurrentCheckpoints(1);

        env.getCheckpointConfig()
                .setMinPauseBetweenCheckpoints(
                        AppConfig.CHECKPOINT_MIN_PAUSE_MS
                );

        env.getCheckpointConfig()
                .setCheckpointTimeout(
                        AppConfig.CHECKPOINT_TIMEOUT_MS
                );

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

        Configuration config =
                new Configuration();

        config.set(
                CheckpointingOptions.CHECKPOINT_STORAGE,
                "filesystem"
        );

        config.set(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY,
                AppConfig.CHECKPOINT_DIRECTORY
        );

        config.set(
                RestartStrategyOptions.RESTART_STRATEGY,
                "fixed-delay"
        );

        config.set(
                RestartStrategyOptions
                        .RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS,
                AppConfig.RESTART_ATTEMPTS
        );

        config.set(
                RestartStrategyOptions
                        .RESTART_STRATEGY_FIXED_DELAY_DELAY,
                Duration.ofSeconds(
                        AppConfig.RESTART_DELAY_SECONDS
                )
        );

        env.configure(config);

        /*
         * ============================================================
         * 4. COMMON CONFIGURATION
         * ============================================================
         */

        ObjectMapper objectMapper =
                new ObjectMapper();

        Properties kafkaSinkProperties =
                new Properties();

        kafkaSinkProperties.setProperty(
                "transaction.timeout.ms",
                AppConfig.KAFKA_TRANSACTION_TIMEOUT_MS
        );

        /*
         * ============================================================
         * 5. TRANSACTIONS KAFKA SOURCE
         * ============================================================
         */

        KafkaSource<String> transactionSource =
                KafkaSource.<String>builder()
                        .setBootstrapServers(
                                AppConfig.KAFKA_BOOTSTRAP_SERVERS
                        )
                        .setTopics(
                                AppConfig.TRANSACTIONS_TOPIC
                        )
                        .setGroupId(
                                AppConfig.TRANSACTIONS_CONSUMER_GROUP
                        )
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
         * ============================================================
         * 6. TRANSACTION PARSING + DLQ
         * ============================================================
         *
         * Валидный JSON:
         *
         * transactions
         *      ↓
         * TransactionParserFunction
         *      ↓
         * Transaction
         *
         *
         * Невалидный JSON:
         *
         * transactions
         *      ↓
         * TransactionParserFunction
         *      ↓
         * Side Output
         *      ↓
         * DeadLetterMessage
         *      ↓
         * transactions-dlq
         */

        SingleOutputStreamOperator<Transaction> transactions =
                transactionJson
                        .process(
                                new TransactionParserFunction()
                        )
                        .name(
                                "Transaction JSON Parser"
                        );

        DataStream<DeadLetterMessage> deadLetters =
                transactions.getSideOutput(
                        TransactionParserFunction.DLQ_TAG
                );

        /*
         * DeadLetterMessage -> JSON
         */

        DataStream<String> deadLetterJson =
                deadLetters.map(
                        new MapFunction<
                                DeadLetterMessage,
                                String>() {

                            @Override
                            public String map(
                                    DeadLetterMessage deadLetter
                            ) throws Exception {

                                return objectMapper
                                        .writeValueAsString(
                                                deadLetter
                                        );
                            }
                        }
                );

        /*
         * ============================================================
         * 7. EXCHANGE RATE KAFKA SOURCE
         * ============================================================
         */

        KafkaSource<String> exchangeRateSource =
                KafkaSource.<String>builder()
                        .setBootstrapServers(
                                AppConfig.KAFKA_BOOTSTRAP_SERVERS
                        )
                        .setTopics(
                                AppConfig.EXCHANGE_RATES_TOPIC
                        )
                        .setGroupId(
                                AppConfig.EXCHANGE_RATES_CONSUMER_GROUP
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
                        new MapFunction<
                                String,
                                ExchangeRate>() {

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
         * 8. BROADCAST STATE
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
         * 9. KEY TRANSACTIONS
         * ============================================================
         */

        KeyedStream<Transaction, String>
                keyedTransactions =
                transactions.keyBy(
                        Transaction::getAccountId
                );

        /*
         * ============================================================
         * 10. CURRENCY CONVERSION
         * ============================================================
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
         * 11. EVENT TIME + WATERMARKS
         * ============================================================
         */

        DataStream<ConvertedTransaction>
                convertedTransactionsWithWatermarks =
                convertedTransactions
                        .assignTimestampsAndWatermarks(
                                WatermarkStrategy
                                        .<ConvertedTransaction>
                                                forBoundedOutOfOrderness(
                                                Duration.ofSeconds(
                                                        AppConfig
                                                                .WATERMARK_OUT_OF_ORDER_SECONDS
                                                )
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
         * 12. TUMBLING EVENT-TIME WINDOW
         * ============================================================
         */

        DataStream<AccountTransactionMetrics> metrics =
                convertedTransactionsWithWatermarks
                        .keyBy(
                                ConvertedTransaction::getAccountId
                        )
                        .window(
                                TumblingEventTimeWindows.of(
                                        Duration.ofMinutes(
                                                AppConfig.WINDOW_SIZE_MINUTES
                                        )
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

                                        out.collect(
                                                result
                                        );
                                    }
                                }
                        );

        /*
         * ============================================================
         * 13. CONVERTED TRANSACTION -> JSON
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
         * 14. METRICS -> JSON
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
         * 15. CONVERTED TRANSACTION KAFKA SINK
         * ============================================================
         */

        KafkaSink<String> convertedTransactionSink =
                KafkaSink.<String>builder()
                        .setBootstrapServers(
                                AppConfig.KAFKA_BOOTSTRAP_SERVERS
                        )
                        .setRecordSerializer(
                                KafkaRecordSerializationSchema
                                        .builder()
                                        .setTopic(
                                                AppConfig
                                                        .CONVERTED_TRANSACTIONS_TOPIC
                                        )
                                        .setValueSerializationSchema(
                                                new SimpleStringSchema()
                                        )
                                        .build()
                        )
                        .setDeliveryGuarantee(
                                DeliveryGuarantee.EXACTLY_ONCE
                        )
                        .setTransactionalIdPrefix(
                                AppConfig
                                        .CONVERTED_TRANSACTIONAL_ID_PREFIX
                        )
                        .setKafkaProducerConfig(
                                kafkaSinkProperties
                        )
                        .build();

        /*
         * ============================================================
         * 16. METRICS KAFKA SINK
         * ============================================================
         */

        KafkaSink<String> metricsSink =
                KafkaSink.<String>builder()
                        .setBootstrapServers(
                                AppConfig.KAFKA_BOOTSTRAP_SERVERS
                        )
                        .setRecordSerializer(
                                KafkaRecordSerializationSchema
                                        .builder()
                                        .setTopic(
                                                AppConfig
                                                        .TRANSACTION_METRICS_TOPIC
                                        )
                                        .setValueSerializationSchema(
                                                new SimpleStringSchema()
                                        )
                                        .build()
                        )
                        .setDeliveryGuarantee(
                                DeliveryGuarantee.EXACTLY_ONCE
                        )
                        .setTransactionalIdPrefix(
                                AppConfig
                                        .METRICS_TRANSACTIONAL_ID_PREFIX
                        )
                        .setKafkaProducerConfig(
                                kafkaSinkProperties
                        )
                        .build();

        /*
         * ============================================================
         * 17. DLQ KAFKA SINK
         * ============================================================
         */

        KafkaSink<String> deadLetterSink =
                KafkaSink.<String>builder()
                        .setBootstrapServers(
                                AppConfig.KAFKA_BOOTSTRAP_SERVERS
                        )
                        .setRecordSerializer(
                                KafkaRecordSerializationSchema
                                        .builder()
                                        .setTopic(
                                                AppConfig
                                                        .TRANSACTIONS_DLQ_TOPIC
                                        )
                                        .setValueSerializationSchema(
                                                new SimpleStringSchema()
                                        )
                                        .build()
                        )
                        .setDeliveryGuarantee(
                                DeliveryGuarantee.EXACTLY_ONCE
                        )
                        .setTransactionalIdPrefix(
                                AppConfig
                                        .DLQ_TRANSACTIONAL_ID_PREFIX
                        )
                        .setKafkaProducerConfig(
                                kafkaSinkProperties
                        )
                        .build();

        /*
         * ============================================================
         * 18. OUTPUTS
         * ============================================================
         */

        // Для локальной отладки
        convertedTransactions.print();

        // Оконные метрики
        metrics.print();

        // Валидные сконвертированные транзакции
        convertedJson.sinkTo(
                convertedTransactionSink
        );

        // Агрегированные метрики
        metricsJson.sinkTo(
                metricsSink
        );

        // Ошибочные входные сообщения
        deadLetterJson.sinkTo(
                deadLetterSink
        );

        /*
         * ============================================================
         * 19. START FLINK JOB
         * ============================================================
         */

        env.execute(
                "Kafka Currency Conversion Job"
        );
    }
}