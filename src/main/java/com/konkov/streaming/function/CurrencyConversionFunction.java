package com.konkov.streaming.function;

import com.konkov.streaming.model.ConvertedTransaction;
import com.konkov.streaming.model.ExchangeRate;
import com.konkov.streaming.model.Transaction;

import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapStateDescriptor;

import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;

import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;

import org.apache.flink.util.Collector;

public class CurrencyConversionFunction
        extends KeyedBroadcastProcessFunction<
        String,
        Transaction,
        ExchangeRate,
        ConvertedTransaction>
        implements CheckpointedFunction, CheckpointListener {

    /*
     * ============================================================
     * BROADCAST STATE DESCRIPTOR
     * ============================================================
     */

    private final MapStateDescriptor<String, ExchangeRate>
            exchangeRateStateDescriptor;

    /*
     * ============================================================
     * FLINK MANAGED OPERATOR STATE
     * ============================================================
     *
     * failureArmed сохраняется в checkpoint.
     */

    private transient ListState<Boolean> failureState;

    /*
     * false -> тестовое падение ещё не подготовлено
     * true  -> мы нашли подходящую transaction и ждём checkpoint
     */
    private boolean failureArmed = false;

    /*
     * ============================================================
     * RUNTIME-ONLY STATE
     * ============================================================
     *
     * Эти переменные НЕ сохраняются в checkpoint.
     */

    /*
     * После успешного checkpoint ставим true.
     * Следующее ЛЮБОЕ событие вызовет controlled failure.
     */
    private transient boolean failNow = false;

    /*
     * true означает, что текущий экземпляр функции
     * уже восстановлен из checkpoint.
     *
     * После recovery повторное тестовое падение запрещаем.
     */
    private transient boolean restoredFromCheckpoint = false;

    /*
     * Защита от повторного выставления failNow=true
     * во время первоначального запуска.
     */
    private transient boolean failureScheduled = false;

    public CurrencyConversionFunction(
            MapStateDescriptor<String, ExchangeRate>
                    exchangeRateStateDescriptor
    ) {

        this.exchangeRateStateDescriptor =
                exchangeRateStateDescriptor;
    }

    /*
     * ============================================================
     * INITIALIZE / RESTORE STATE
     * ============================================================
     */

    @Override
    public void initializeState(
            FunctionInitializationContext context
    ) throws Exception {

        ListStateDescriptor<Boolean> failureStateDescriptor =
                new ListStateDescriptor<>(
                        "failure-test-state",
                        Boolean.class
                );

        failureState =
                context
                        .getOperatorStateStore()
                        .getListState(
                                failureStateDescriptor
                        );

        failureArmed = false;
        failNow = false;
        failureScheduled = false;

        restoredFromCheckpoint =
                context.isRestored();

        /*
         * Если job восстанавливается,
         * читаем failureArmed из последнего checkpoint.
         */
        if (context.isRestored()) {

            for (Boolean value : failureState.get()) {

                if (Boolean.TRUE.equals(value)) {
                    failureArmed = true;
                }
            }

            System.out.println(
                    ">>> STATE RESTORED"
                            + ", failureArmed="
                            + failureArmed
                            + ", repeated test failure disabled"
            );
        }
    }

    /*
     * ============================================================
     * SNAPSHOT STATE
     * ============================================================
     */

    @Override
    public void snapshotState(
            FunctionSnapshotContext context
    ) throws Exception {

        failureState.clear();

        failureState.add(
                failureArmed
        );

        System.out.println(
                ">>> CHECKPOINT SNAPSHOT "
                        + context.getCheckpointId()
                        + ", failureArmed="
                        + failureArmed
        );
    }

    /*
     * ============================================================
     * CHECKPOINT SUCCESSFULLY COMPLETED
     * ============================================================
     */

    @Override
    public void notifyCheckpointComplete(
            long checkpointId
    ) {

        /*
         * Controlled failure разрешаем только:
         *
         * 1. failure уже armed;
         * 2. это первоначальный запуск, а не recovery;
         * 3. failure ещё не был запланирован.
         */
        if (failureArmed
                && !restoredFromCheckpoint
                && !failureScheduled) {

            failureScheduled = true;
            failNow = true;

            System.out.println(
                    ">>> CHECKPOINT COMPLETED "
                            + checkpointId
                            + ", controlled failure is ready"
            );
        }
    }

    /*
     * ============================================================
     * CONTROLLED FAILURE
     * ============================================================
     *
     * Вызываем из ОБОИХ входных потоков.
     *
     * Поэтому после успешного checkpoint не имеет значения,
     * что придёт следующим:
     *
     * Transaction
     * или
     * ExchangeRate
     *
     * job гарантированно упадёт.
     */

    private void triggerControlledFailureIfReady() {

        if (!failNow) {
            return;
        }

        failNow = false;

        System.err.println(
                "!!! CONTROLLED FAILURE AFTER CHECKPOINT !!!"
        );

        throw new RuntimeException(
                "CONTROLLED FAILURE TEST"
        );
    }

    /*
     * ============================================================
     * EXCHANGE RATE STREAM
     * ============================================================
     */

    @Override
    public void processBroadcastElement(
            ExchangeRate exchangeRate,
            Context ctx,
            Collector<ConvertedTransaction> out
    ) throws Exception {

        /*
         * Если checkpoint уже завершился,
         * даже ExchangeRate может инициировать тестовое падение.
         */
        triggerControlledFailureIfReady();

        String key =
                exchangeRate.getSourceCurrency()
                        + "-"
                        + exchangeRate.getTargetCurrency();

        BroadcastState<String, ExchangeRate> state =
                ctx.getBroadcastState(
                        exchangeRateStateDescriptor
                );

        state.put(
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

    /*
     * ============================================================
     * TRANSACTION STREAM
     * ============================================================
     */

    @Override
    public void processElement(
            Transaction transaction,
            ReadOnlyContext ctx,
            Collector<ConvertedTransaction> out
    ) throws Exception {

        /*
         * Если checkpoint уже завершился,
         * Transaction также может инициировать падение.
         */
        triggerControlledFailureIfReady();

        /*
         * ========================================================
         * ARM CONTROLLED FAILURE
         * ========================================================
         *
         * На первоначальном запуске ищем transaction > 4000 DKK.
         *
         * После recovery этот код больше не нужен:
         * failureArmed уже восстановится из checkpoint.
         */

        if (!restoredFromCheckpoint
                && !failureArmed
                && transaction.getAmount() > 4000) {

            failureArmed = true;

            System.out.println(
                    ">>> FAILURE ARMED"
                            + " transactionId="
                            + transaction.getTransactionId()
                            + ", amount="
                            + transaction.getAmount()
            );
        }

        /*
         * ========================================================
         * READ EXCHANGE RATE
         * ========================================================
         */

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

        /*
         * ========================================================
         * CURRENCY CONVERSION
         * ========================================================
         */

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