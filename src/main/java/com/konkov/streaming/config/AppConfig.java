package com.konkov.streaming.config;

public final class AppConfig {

    private AppConfig() {
    }

    /*
     * ============================================================
     * KAFKA CONNECTION
     * ============================================================
     */

    public static final String KAFKA_BOOTSTRAP_SERVERS =
            getEnv(
                    "KAFKA_BOOTSTRAP_SERVERS",
                    "localhost:9092"
            );

    /*
     * ============================================================
     * KAFKA TOPICS
     * ============================================================
     */

    public static final String TRANSACTIONS_TOPIC =
            getEnv(
                    "TRANSACTIONS_TOPIC",
                    "transactions"
            );

    public static final String EXCHANGE_RATES_TOPIC =
            getEnv(
                    "EXCHANGE_RATES_TOPIC",
                    "exchange-rates"
            );

    public static final String CONVERTED_TRANSACTIONS_TOPIC =
            getEnv(
                    "CONVERTED_TRANSACTIONS_TOPIC",
                    "converted-transactions"
            );

    public static final String TRANSACTION_METRICS_TOPIC =
            getEnv(
                    "TRANSACTION_METRICS_TOPIC",
                    "transaction-metrics"
            );

    public static final String TRANSACTIONS_DLQ_TOPIC =
            getEnv(
                    "TRANSACTIONS_DLQ_TOPIC",
                    "transactions-dlq"
            );

    /*
     * ============================================================
     * KAFKA CONSUMER GROUPS
     * ============================================================
     */

    public static final String TRANSACTIONS_CONSUMER_GROUP =
            getEnv(
                    "TRANSACTIONS_CONSUMER_GROUP",
                    "flink-currency-converter"
            );

    public static final String EXCHANGE_RATES_CONSUMER_GROUP =
            getEnv(
                    "EXCHANGE_RATES_CONSUMER_GROUP",
                    "flink-exchange-rate-consumer"
            );

    /*
     * ============================================================
     * KAFKA TRANSACTIONAL ID PREFIXES
     * ============================================================
     */

    public static final String CONVERTED_TRANSACTIONAL_ID_PREFIX =
            getEnv(
                    "CONVERTED_TRANSACTIONAL_ID_PREFIX",
                    "currency-converter-"
            );

    public static final String METRICS_TRANSACTIONAL_ID_PREFIX =
            getEnv(
                    "METRICS_TRANSACTIONAL_ID_PREFIX",
                    "transaction-metrics-"
            );

    public static final String DLQ_TRANSACTIONAL_ID_PREFIX =
            getEnv(
                    "DLQ_TRANSACTIONAL_ID_PREFIX",
                    "transactions-dlq-"
            );

    /*
     * ============================================================
     * FLINK CHECKPOINTING
     * ============================================================
     */

    public static final String CHECKPOINT_DIRECTORY =
            getEnv(
                    "CHECKPOINT_DIRECTORY",
                    "file:///tmp/flink-checkpoints"
            );

    public static final long CHECKPOINT_INTERVAL_MS =
            getLongEnv(
                    "CHECKPOINT_INTERVAL_MS",
                    10_000L
            );

    public static final long CHECKPOINT_MIN_PAUSE_MS =
            getLongEnv(
                    "CHECKPOINT_MIN_PAUSE_MS",
                    5_000L
            );

    public static final long CHECKPOINT_TIMEOUT_MS =
            getLongEnv(
                    "CHECKPOINT_TIMEOUT_MS",
                    60_000L
            );

    /*
     * ============================================================
     * RESTART STRATEGY
     * ============================================================
     */

    public static final int RESTART_ATTEMPTS =
            getIntEnv(
                    "RESTART_ATTEMPTS",
                    3
            );

    public static final long RESTART_DELAY_SECONDS =
            getLongEnv(
                    "RESTART_DELAY_SECONDS",
                    5L
            );

    /*
     * ============================================================
     * STREAM PROCESSING
     * ============================================================
     */

    public static final String TARGET_CURRENCY =
            getEnv(
                    "TARGET_CURRENCY",
                    "EUR"
            );

    public static final long WINDOW_SIZE_MINUTES =
            getLongEnv(
                    "WINDOW_SIZE_MINUTES",
                    5L
            );

    public static final long WATERMARK_OUT_OF_ORDER_SECONDS =
            getLongEnv(
                    "WATERMARK_OUT_OF_ORDER_SECONDS",
                    5L
            );

    /*
     * ============================================================
     * KAFKA TRANSACTIONS
     * ============================================================
     */

    public static final String KAFKA_TRANSACTION_TIMEOUT_MS =
            getEnv(
                    "KAFKA_TRANSACTION_TIMEOUT_MS",
                    "600000"
            );

    /*
     * ============================================================
     * ENV HELPERS
     * ============================================================
     */

    private static String getEnv(
            String name,
            String defaultValue
    ) {

        String value =
                System.getenv(name);

        if (value == null || value.isBlank()) {
            return defaultValue;
        }

        return value;
    }

    private static long getLongEnv(
            String name,
            long defaultValue
    ) {

        String value =
                System.getenv(name);

        if (value == null || value.isBlank()) {
            return defaultValue;
        }

        return Long.parseLong(value);
    }

    private static int getIntEnv(
            String name,
            int defaultValue
    ) {

        String value =
                System.getenv(name);

        if (value == null || value.isBlank()) {
            return defaultValue;
        }

        return Integer.parseInt(value);
    }
}