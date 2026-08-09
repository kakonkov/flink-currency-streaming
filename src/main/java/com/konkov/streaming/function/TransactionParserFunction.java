package com.konkov.streaming.function;

import com.fasterxml.jackson.databind.ObjectMapper;

import com.konkov.streaming.model.DeadLetterMessage;
import com.konkov.streaming.model.Transaction;

import org.apache.flink.streaming.api.functions.ProcessFunction;

import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TransactionParserFunction
        extends ProcessFunction<String, Transaction> {

    /*
     * ============================================================
     * LOGGER
     * ============================================================
     */

    private static final Logger LOG =
            LoggerFactory.getLogger(
                    TransactionParserFunction.class
            );

    /*
     * ============================================================
     * DLQ SIDE OUTPUT
     * ============================================================
     */

    public static final OutputTag<DeadLetterMessage> DLQ_TAG =
            new OutputTag<DeadLetterMessage>(
                    "transactions-dlq"
            ) {
            };

    /*
     * ============================================================
     * JSON MAPPER
     * ============================================================
     */

    private transient ObjectMapper objectMapper;

    /*
     * ============================================================
     * INITIALIZATION
     * ============================================================
     */

    @Override
    public void open(
            org.apache.flink.api.common.functions.OpenContext openContext
    ) {

        objectMapper =
                new ObjectMapper();

        LOG.info(
                "TransactionParserFunction initialized"
        );
    }

    /*
     * ============================================================
     * PROCESS TRANSACTION
     * ============================================================
     */

    @Override
    public void processElement(
            String json,
            Context ctx,
            Collector<Transaction> out
    ) {

        try {

            /*
             * ----------------------------------------------------
             * VALID MESSAGE
             * ----------------------------------------------------
             */

            Transaction transaction =
                    objectMapper.readValue(
                            json,
                            Transaction.class
                    );

            out.collect(
                    transaction
            );

            LOG.debug(
                    "Transaction parsed successfully. "
                            + "transactionId={}",
                    transaction.getTransactionId()
            );

        } catch (Exception e) {

            /*
             * ----------------------------------------------------
             * INVALID MESSAGE -> DLQ
             * ----------------------------------------------------
             */

            DeadLetterMessage deadLetterMessage =
                    new DeadLetterMessage(
                            json,
                            e.getMessage(),
                            System.currentTimeMillis()
                    );

            ctx.output(
                    DLQ_TAG,
                    deadLetterMessage
            );

            LOG.warn(
                    "Invalid transaction sent to DLQ. "
                            + "message={}, error={}",
                    json,
                    e.getMessage()
            );
        }
    }
}