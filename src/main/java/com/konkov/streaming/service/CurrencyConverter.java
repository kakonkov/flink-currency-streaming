package com.konkov.streaming.service;

public final class CurrencyConverter {

    private CurrencyConverter() {
    }

    public static double convert(
            double amount,
            double exchangeRate
    ) {
        return amount * exchangeRate;
    }
}