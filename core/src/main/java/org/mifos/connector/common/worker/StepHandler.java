package org.mifos.connector.common.worker;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.camunda.zeebe.client.api.command.CompleteJobCommandStep1;
import io.camunda.zeebe.client.api.response.ActivatedJob;
import io.camunda.zeebe.client.api.worker.JobClient;
import io.camunda.zeebe.client.api.worker.JobHandler;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.UnaryOperator;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClientResponseException;

/**
 * Runs a {@link Step} and tells Zeebe what happened: an exception means "try again", a
 * {@link TransactionFailedException} means "fail the transaction", and a money step that never gets a clear answer
 * stops for a person.
 */
@Slf4j
public final class StepHandler implements JobHandler {

    private final Step step;
    private final UnaryOperator<Map<String, Object>> ifFailed;
    private final boolean movesMoney;

    private StepHandler(Step step, UnaryOperator<Map<String, Object>> ifFailed, boolean movesMoney) {
        this.step = step;
        this.ifFailed = ifFailed;
        this.movesMoney = movesMoney;
    }

    /**
     * A step that moves no money: after the last try the transaction fails. ifFailed returns the variables for the
     * workflow's failure branch; null if it has none, and then every failure stops for a person.
     */
    public static StepHandler step(Step step, UnaryOperator<Map<String, Object>> ifFailed) {
        return new StepHandler(step, ifFailed, false);
    }

    /** A step that moves money: after the last try it stops for a person, because the money may have moved. */
    public static StepHandler moneyStep(Step step, UnaryOperator<Map<String, Object>> ifFailed) {
        return new StepHandler(step, ifFailed, true);
    }

    @Override
    public void handle(JobClient client, ActivatedJob job) {
        CompleteJobCommandStep1 complete;
        try {
            Map<String, Object> result = run(job);
            // setting the variables writes them to JSON, so a value that can't be written fails here
            complete = client.newCompleteCommand(job).variables(result);
        } catch (Throwable failure) {
            // Throwable: the Zeebe client catches only Exception, so after an Error the job would repeat forever
            report(job, failure);
            boolean stop = failure instanceof CannotRetryException || failure instanceof TransactionFailedException && ifFailed == null;
            // a task with retries="0" still runs once, so the count can't go below zero
            int left = stop ? 0 : Math.max(job.getRetries() - 1, 0);
            client.newFailCommand(job).retries(left).retryBackoff(Duration.ofSeconds(left == 1 ? 60 : 10)).errorMessage(describe(failure))
                    .send().join();
            return;
        }
        // outside the try: if this fails after the money moved, the transaction must not be reported as failed
        complete.send().join();
    }

    /** The variables to complete the job with: the step's, or those of the failure branch. */
    private Map<String, Object> run(ActivatedJob job) throws Exception {
        try {
            return step.run(job.getVariablesAsMap());
        } catch (Throwable failure) {
            boolean refused = failure instanceof TransactionFailedException;
            if (ifFailed == null || failure instanceof CannotRetryException || !refused && (movesMoney || job.getRetries() > 1)) {
                throw failure;
            }
            report(job, failure);
            return failed(job, failure instanceof TransactionFailedException refusal ? refusal.variables()
                    : Map.of("errorInformation", describe(failure)));
        }
    }

    private Map<String, Object> failed(ActivatedJob job, Map<String, Object> failure) {
        Map<String, Object> variables = new HashMap<>(job.getVariablesAsMap());
        variables.putAll(failure);
        Map<String, Object> result = new HashMap<>(failure);
        result.putAll(ifFailed.apply(variables));
        return result;
    }

    private static void report(ActivatedJob job, Throwable failure) {
        log.warn("Job {} of type {} in process instance {} failed: {}", job.getKey(), job.getType(), job.getProcessInstanceKey(),
                describe(failure));
        log.debug("Job {} failed", job.getKey(), failure);
    }

    /**
     * The text for the incident and the log. Any exception's message can name a customer, so only the messages of the
     * exceptions we throw on purpose are used: CannotRetryException, TransactionFailedException and
     * IllegalStateException. A step that wants its own text in the incident throws IllegalStateException with a message
     * that names no customer.
     */
    static String describe(Throwable failure) {
        if (failure instanceof RestClientResponseException response) {
            return "HTTP " + response.getStatusCode().value();
        }
        if (failure instanceof ResourceAccessException) {
            return "No answer: " + Objects.requireNonNullElse(failure.getCause(), failure).getClass().getSimpleName();
        }
        if (failure instanceof JsonProcessingException) {
            return "Unreadable JSON";
        }
        boolean ours = failure instanceof CannotRetryException || failure instanceof TransactionFailedException
                || failure instanceof IllegalStateException;
        return ours && failure.getMessage() != null ? failure.getMessage() : failure.getClass().getSimpleName();
    }
}
