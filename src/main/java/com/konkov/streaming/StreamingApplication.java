package com.konkov.streaming;

import com.konkov.streaming.model.Transaction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import com.konkov.streaming.model.ConvertedTransaction;

public class StreamingApplication {

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<Transaction> transactions = env.fromData(
                new Transaction(
                        "tx-1001",
                        "acc-10",
                        1000.0,
                        "DKK",
                        System.currentTimeMillis()
                ),
                new Transaction(
                        "tx-1002",
                        "acc-20",
                        250.0,
                        "DKK",
                        System.currentTimeMillis()
                ),
                new Transaction(
                        "tx-1003",
                        "acc-10",
                        500.0,
                        "DKK",
                        System.currentTimeMillis()
                )
        );

        DataStream<ConvertedTransaction> convertedTransactions =
                transactions.map(new MapFunction<Transaction, ConvertedTransaction>() {
                    @Override
                    public ConvertedTransaction map(Transaction transaction) {

                        double exchangeRate = 0.134;

                        double convertedAmount =
                                transaction.getAmount() * exchangeRate;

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
                });

        convertedTransactions.print();

        env.execute("Currency Conversion Streaming Job");
    }
}