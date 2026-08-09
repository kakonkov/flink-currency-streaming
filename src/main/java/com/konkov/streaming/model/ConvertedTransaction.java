package com.konkov.streaming.model;

public class ConvertedTransaction {

    private String transactionId;
    private String accountId;
    private double originalAmount;
    private String originalCurrency;
    private double convertedAmount;
    private String targetCurrency;
    private double exchangeRate;
    private long timestamp;

    public ConvertedTransaction() {
    }

    public ConvertedTransaction(
            String transactionId,
            String accountId,
            double originalAmount,
            String originalCurrency,
            double convertedAmount,
            String targetCurrency,
            double exchangeRate,
            long timestamp
    ) {
        this.transactionId = transactionId;
        this.accountId = accountId;
        this.originalAmount = originalAmount;
        this.originalCurrency = originalCurrency;
        this.convertedAmount = convertedAmount;
        this.targetCurrency = targetCurrency;
        this.exchangeRate = exchangeRate;
        this.timestamp = timestamp;
    }

    public String getTransactionId() {
        return transactionId;
    }

    public void setTransactionId(String transactionId) {
        this.transactionId = transactionId;
    }

    public String getAccountId() {
        return accountId;
    }

    public void setAccountId(String accountId) {
        this.accountId = accountId;
    }

    public double getOriginalAmount() {
        return originalAmount;
    }

    public void setOriginalAmount(double originalAmount) {
        this.originalAmount = originalAmount;
    }

    public String getOriginalCurrency() {
        return originalCurrency;
    }

    public void setOriginalCurrency(String originalCurrency) {
        this.originalCurrency = originalCurrency;
    }

    public double getConvertedAmount() {
        return convertedAmount;
    }

    public void setConvertedAmount(double convertedAmount) {
        this.convertedAmount = convertedAmount;
    }

    public String getTargetCurrency() {
        return targetCurrency;
    }

    public void setTargetCurrency(String targetCurrency) {
        this.targetCurrency = targetCurrency;
    }

    public double getExchangeRate() {
        return exchangeRate;
    }

    public void setExchangeRate(double exchangeRate) {
        this.exchangeRate = exchangeRate;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    @Override
    public String toString() {
        return "ConvertedTransaction{" +
                "transactionId='" + transactionId + '\'' +
                ", accountId='" + accountId + '\'' +
                ", originalAmount=" + originalAmount +
                ", originalCurrency='" + originalCurrency + '\'' +
                ", convertedAmount=" + convertedAmount +
                ", targetCurrency='" + targetCurrency + '\'' +
                ", exchangeRate=" + exchangeRate +
                ", timestamp=" + timestamp +
                '}';
    }
}