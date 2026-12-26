package com.github.boredengineer.kafka.connect.azure.flowlogs;

/** The blob content does not look like an Azure flow log ({"records":[...]}). Not retriable. */
public class FlowLogFormatException extends RuntimeException {
    public FlowLogFormatException(String message) {
        super(message);
    }

    public FlowLogFormatException(String message, Throwable cause) {
        super(message, cause);
    }
}
