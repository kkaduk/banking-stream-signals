package io.bankstream.flink.model;

public class KafkaInput {
    public ResolvedTransaction transaction;
    public String position;
    public String error;

    public KafkaInput() {}

    public KafkaInput(ResolvedTransaction transaction, String position, String error) {
        this.transaction = transaction;
        this.position = position;
        this.error = error;
    }
}
