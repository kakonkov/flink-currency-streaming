package com.konkov.streaming;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.konkov.streaming.model.Transaction;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class TransactionJsonTest {

    private final ObjectMapper objectMapper =
            new ObjectMapper();

    /*
     * ============================================================
     * VALID TRANSACTION
     * ============================================================
     */

    @Test
    void shouldDeserializeValidTransactionJson()
            throws Exception {

        String json = """
                {
                  "transactionId": "tx-1001",
                  "accountId": "acc-10",
                  "amount": 1000.0,
                  "currency": "DKK",
                  "timestamp": 1786277000000
                }
                """;

        Transaction transaction =
                objectMapper.readValue(
                        json,
                        Transaction.class
                );

        assertNotNull(transaction);

        assertEquals(
                "tx-1001",
                transaction.getTransactionId()
        );

        assertEquals(
                "acc-10",
                transaction.getAccountId()
        );

        assertEquals(
                1000.0,
                transaction.getAmount(),
                0.000001
        );

        assertEquals(
                "DKK",
                transaction.getCurrency()
        );

        assertEquals(
                1786277000000L,
                transaction.getTimestamp()
        );
    }

    /*
     * ============================================================
     * INVALID TRANSACTION
     * ============================================================
     */

    @Test
    void shouldRejectTransactionWithInvalidAmount() {

        String json = """
                {
                  "transactionId": "broken-001",
                  "accountId": "acc-1",
                  "amount": "NOT_A_NUMBER",
                  "currency": "DKK",
                  "timestamp": 1786277000000
                }
                """;

        Exception exception =
                assertThrows(
                        Exception.class,
                        () -> objectMapper.readValue(
                                json,
                                Transaction.class
                        )
                );

        assertNotNull(
                exception.getMessage()
        );
    }
}