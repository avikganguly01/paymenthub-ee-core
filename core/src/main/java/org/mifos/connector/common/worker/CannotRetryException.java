package org.mifos.connector.common.worker;

/** Trying again can never help. */
public class CannotRetryException extends RuntimeException {

    public CannotRetryException(String message) {
        super(message);
    }
}
