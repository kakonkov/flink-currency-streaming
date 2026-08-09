package com.konkov.streaming;

import com.konkov.streaming.service.CurrencyConverter;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CurrencyConverterTest {

    @Test
    void shouldConvertDkkToEur() {

        double amount = 1000.0;
        double exchangeRate = 0.134;

        double result =
                CurrencyConverter.convert(
                        amount,
                        exchangeRate
                );

        assertEquals(
                134.0,
                result,
                0.000001
        );
    }

    @Test
    void shouldConvertDecimalAmount() {

        double amount = 250.50;
        double exchangeRate = 0.134;

        double result =
                CurrencyConverter.convert(
                        amount,
                        exchangeRate
                );

        assertEquals(
                33.567,
                result,
                0.000001
        );
    }
}