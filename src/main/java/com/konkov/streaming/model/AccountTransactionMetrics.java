package com.konkov.streaming.model;

public class AccountTransactionMetrics {

    private String accountId;
    private long windowStart;
    private long windowEnd;
    private long transactionCount;
    private double totalAmountEur;
    private double averageAmountEur;

    public AccountTransactionMetrics() {
    }

    public AccountTransactionMetrics(
            String accountId,
            long windowStart,
            long windowEnd,
            long transactionCount,
            double totalAmountEur,
            double averageAmountEur
    ) {
        this.accountId = accountId;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.transactionCount = transactionCount;
        this.totalAmountEur = totalAmountEur;
        this.averageAmountEur = averageAmountEur;
    }

    public String getAccountId() {
        return accountId;
    }

    public void setAccountId(String accountId) {
        this.accountId = accountId;
    }

    public long getWindowStart() {
        return windowStart;
    }

    public void setWindowStart(long windowStart) {
        this.windowStart = windowStart;
    }

    public long getWindowEnd() {
        return windowEnd;
    }

    public void setWindowEnd(long windowEnd) {
        this.windowEnd = windowEnd;
    }

    public long getTransactionCount() {
        return transactionCount;
    }

    public void setTransactionCount(long transactionCount) {
        this.transactionCount = transactionCount;
    }

    public double getTotalAmountEur() {
        return totalAmountEur;
    }

    public void setTotalAmountEur(double totalAmountEur) {
        this.totalAmountEur = totalAmountEur;
    }

    public double getAverageAmountEur() {
        return averageAmountEur;
    }

    public void setAverageAmountEur(double averageAmountEur) {
        this.averageAmountEur = averageAmountEur;
    }

    @Override
    public String toString() {
        return "AccountTransactionMetrics{" +
                "accountId='" + accountId + '\'' +
                ", windowStart=" + windowStart +
                ", windowEnd=" + windowEnd +
                ", transactionCount=" + transactionCount +
                ", totalAmountEur=" + totalAmountEur +
                ", averageAmountEur=" + averageAmountEur +
                '}';
    }
}