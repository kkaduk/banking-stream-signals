package io.bankstream.flink.model;

public class KafkaEvent {
    public String topic;
    public String key;
    public String value;

    public KafkaEvent() {}

    public KafkaEvent(String topic, String key, String value) {
        this.topic = topic;
        this.key = key;
        this.value = value;
    }
}
