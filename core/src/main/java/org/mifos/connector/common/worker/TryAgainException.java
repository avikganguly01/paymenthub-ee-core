package org.mifos.connector.common.worker;

/**
 * Try again, and show this text in the incident and the log, so it must name no customer. Every other exception is
 * tried again too, apart from {@link CannotRetryException} and {@link TransactionFailedException}, but its text is not
 * shown.
 */
public class TryAgainException extends RuntimeException {

    public TryAgainException(String message) {
        super(message);
    }
}
