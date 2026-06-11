package org.example.protocol;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

public class Message {
    private final String id;
    private final String from;
    private final String to;
    private final Long seq;
    private final String body;
    private final Long createdAt;

    @JsonCreator
    public Message(@JsonProperty("id") String id,
                   @JsonProperty("from") String from,
                   @JsonProperty("to") String to,
                   @JsonProperty("seq") Long seq,
                   @JsonProperty("body") String body,
                   @JsonProperty("created_at") Long createdAt) {
        this.id = id;
        this.from = from;
        this.to = to;
        this.seq = seq;
        this.body = body;
        this.createdAt = createdAt;
    }

    public String getId() { return id; }
    public String getFrom() { return from; }
    public String getTo() { return to; }
    public Long getSeq() { return seq; }
    public String getBody() { return body; }
    public Long getCreatedAt() { return createdAt; }
}

