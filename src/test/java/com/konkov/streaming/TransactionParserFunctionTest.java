package com.konkov.streaming;

import com.konkov.streaming.function.TransactionParserFunction;
import com.konkov.streaming.model.DeadLetterMessage;
import com.konkov.streaming.model.Transaction;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TransactionParserFunctionTest {

    @Test
    void shouldSendInvalidTransactionToDlq()
            throws Exception {

        /*
         * ============================================================
         * FLINK TEST ENVIRONMENT
         * ============================================================
         */

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment
                        .getExecutionEnvironment();

        env.setParallelism(1);

        /*
         * ============================================================
         * INVALID INPUT
         * ============================================================
         */

        String invalidJson = """
                {
                  "transactionId": "broken-001",
                  "accountId": "acc-1",
                  "amount": "NOT_A_NUMBER",
                  "currency": "DKK",
                  "timestamp": 1786277000000
                }
                """;

        DataStream<String> input =
                env.fromData(
                        invalidJson
                );

        /*
         * ============================================================
         * RUN OUR REAL PARSER
         * ============================================================
         */

        SingleOutputStreamOperator<Transaction> parsed =
                input.process(
                        new TransactionParserFunction()
                );

        /*
         * ============================================================
         * READ DLQ SIDE OUTPUT
         * ============================================================
         */

        DataStream<DeadLetterMessage> dlq =
                parsed.getSideOutput(
                        TransactionParserFunction.DLQ_TAG
                );

        /*
         * executeAndCollect запускает небольшой локальный Flink job
         * и собирает результат DLQ stream.
         */

        List<DeadLetterMessage> result =
                dlq.executeAndCollect(
                        1
                );

        /*
         * ============================================================
         * ASSERTIONS
         * ============================================================
         */

        assertEquals(
                1,
                result.size()
        );

        DeadLetterMessage deadLetter =
                result.get(0);

        assertNotNull(
                deadLetter
        );

        assertTrue(
                deadLetter
                        .getOriginalMessage()
                        .contains(
                                "broken-001"
                        )
        );

        assertTrue(
                deadLetter
                        .getOriginalMessage()
                        .contains(
                                "NOT_A_NUMBER"
                        )
        );

        assertNotNull(
                deadLetter.getErrorMessage()
        );

        assertTrue(
                deadLetter
                        .getErrorMessage()
                        .contains(
                                "double"
                        )
        );
    }
}