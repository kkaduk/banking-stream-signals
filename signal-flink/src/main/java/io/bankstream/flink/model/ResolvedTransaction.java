package io.bankstream.flink.model;

import io.bankstream.contracts.TransactionEvent;

public class ResolvedTransaction {
    public String transactionId;
    public long revision;
    public long eventTime;
    public String senderId;
    public String receiverId;
    public long amountMinor;
    public String currency;
    public String status;
    public String deviceId;
    public String cardId;
    public String ipId;
    public String merchantId;
    public boolean firstPosted;

    public ResolvedTransaction() {}

    public ResolvedTransaction(TransactionEvent event) {
        transactionId = event.transactionId();
        revision = event.revision();
        eventTime = event.eventTime();
        senderId = event.senderId();
        receiverId = event.receiverId();
        amountMinor = event.amountMinor();
        currency = event.currency();
        status = event.status();
        deviceId = event.deviceId();
        cardId = event.cardId();
        ipId = event.ipId();
        merchantId = event.merchantId();
    }

    public TransactionEvent original() {
        return new TransactionEvent(transactionId, revision, eventTime, senderId, receiverId, amountMinor,
                currency, status, deviceId, cardId, ipId, merchantId);
    }

    public String sender() { return "ACCOUNT:" + senderId; }
    public String receiver() { return "ACCOUNT:" + receiverId; }
    public boolean posted() { return "POSTED".equals(status); }
}
