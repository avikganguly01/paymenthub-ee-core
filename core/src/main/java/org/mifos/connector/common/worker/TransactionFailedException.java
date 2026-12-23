package org.mifos.connector.common.worker;

import java.util.LinkedHashMap;
import java.util.Map;

/** The other side clearly said no. */
public class TransactionFailedException extends RuntimeException {

    private final Map<String, Object> variables = new LinkedHashMap<>();

    public TransactionFailedException(String errorCode, String errorInformation) {
        // the message reaches incidents and logs; errorInformation is the other side's text and may name a customer
        super("Refused with error code " + errorCode);
        if (errorCode != null) {
            variables.put("errorCode", errorCode);
        }
        if (errorInformation != null) {
            variables.put("errorInformation", errorInformation);
        }
    }

    /** Adds one more result variable. */
    public TransactionFailedException with(String variable, Object value) {
        variables.put(variable, value);
        return this;
    }

    /** errorCode and errorInformation (when set), then the extras. */
    public Map<String, Object> variables() {
        return new LinkedHashMap<>(variables);
    }
}
