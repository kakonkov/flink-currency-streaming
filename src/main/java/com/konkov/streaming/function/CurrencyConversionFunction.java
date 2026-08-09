package com.konkov.streaming.function;

import com.konkov.streaming.config.AppConfig;
import com.konkov.streaming.model.ConvertedTransaction;
import com.konkov.streaming.model.ExchangeRate;
import com.konkov.streaming.model.Transaction;

import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.konkov.streaming.service.CurrencyConverter;

public class CurrencyConversionFunction
        extends KeyedBroadcastProcessFunction<
        String,
        Transaction,
        ExchangeRate,
        ConvertedTransaction> {

    private static final Logger LOG =
            LoggerFactory.getLogger(
                    CurrencyConversionFunction.class
            );

    /*
     * ============================================================
     * BROADCAST STATE
     * ============================================================
     */

    private final MapStateDescriptor<String, ExchangeRate>
            exchangeRateStateDescriptor;

    public CurrencyConversionFunction(
            MapStateDescriptor<String, ExchangeRate>
                    exchangeRateStateDescriptor
    ) {

        this.exchangeRateStateDescriptor =
                exchangeRateStateDescriptor;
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

        LOG.info(
                "Exchange rate updated: {} = {}",
                key,
                exchangeRate.getRate()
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

        String key =
                transaction.getCurrency()
                        + "-"
                        + AppConfig.TARGET_CURRENCY;

        ExchangeRate exchangeRate =
                ctx
                        .getBroadcastState(
                                exchangeRateStateDescriptor
                        )
                        .get(key);

        /*
         * Курс ещё не получен.
         *
         * Пока такую transaction пропускаем.
         * Позже при желании сделаем buffering/retry.
         */
        if (exchangeRate == null) {

            LOG.warn(
                    "No exchange rate available for {}. "
                            + "Transaction skipped: {}",
                    key,
                    transaction.getTransactionId()
            );

            return;
        }

        /*
         * ========================================================
         * CURRENCY CONVERSION
         * ========================================================
         */

        double convertedAmount =
                CurrencyConverter.convert(
                        transaction.getAmount(),
                        exchangeRate.getRate()
                );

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

        LOG.debug(
                "Transaction converted. "
                        + "transactionId={}, accountId={}, "
                        + "sourceCurrency={}, targetCurrency={}, "
                        + "originalAmount={}, convertedAmount={}, rate={}",
                transaction.getTransactionId(),
                transaction.getAccountId(),
                transaction.getCurrency(),
                exchangeRate.getTargetCurrency(),
                transaction.getAmount(),
                convertedAmount,
                exchangeRate.getRate()
        );

        out.collect(
                convertedTransaction
        );
    }
}