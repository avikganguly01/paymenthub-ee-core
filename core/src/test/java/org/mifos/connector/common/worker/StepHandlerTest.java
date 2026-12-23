package org.mifos.connector.common.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mifos.connector.common.worker.StepHandler.moneyStep;
import static org.mifos.connector.common.worker.StepHandler.step;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.api.ZeebeFuture;
import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.camunda.zeebe.client.api.command.CompleteJobCommandStep1;
import io.camunda.zeebe.client.api.command.FailJobCommandStep1;
import io.camunda.zeebe.client.api.command.FailJobCommandStep1.FailJobCommandStep2;
import io.camunda.zeebe.client.api.response.ActivatedJob;
import io.camunda.zeebe.client.api.worker.JobClient;
import java.io.IOException;
import java.net.ConnectException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;

class StepHandlerTest {

    private static final Map<String, Object> JOB_VARIABLES = Map.of("transactionId", "t1");
    private static final UnaryOperator<Map<String, Object>> FAILED = variables -> Map.of("transferPrepareFailed", true);
    private static final Map<String, Object> REFUSED = Map.of("transferPrepareFailed", true, "errorCode", "51", "errorInformation",
            "no funds", "errorPayload", "{}");

    // new mocks for every job that is run
    private JobClient client;
    private ActivatedJob job;
    private CompleteJobCommandStep1 complete;
    private FailJobCommandStep2 fail;
    private ZeebeFuture<?> sent;

    private void newJob(int retries) {
        client = mock(JobClient.class);
        job = mock(ActivatedJob.class);
        sent = mock(ZeebeFuture.class);
        complete = mock(CompleteJobCommandStep1.class, RETURNS_SELF);
        // one mock for both steps of the fail command: retries() turns the first into the second
        fail = mock(FailJobCommandStep2.class, withSettings().extraInterfaces(FailJobCommandStep1.class).defaultAnswer(RETURNS_SELF));
        when(job.getRetries()).thenReturn(retries);
        when(job.getVariablesAsMap()).thenReturn(JOB_VARIABLES);
        when(client.newCompleteCommand(job)).thenReturn(complete);
        when(client.newFailCommand(job)).thenReturn((FailJobCommandStep1) fail);
        when(complete.send()).thenAnswer(call -> sent);
        when(fail.send()).thenAnswer(call -> sent);
    }

    private void run(StepHandler handler, int retries) throws Exception {
        newJob(retries);
        handler.handle(client, job);
    }

    private static Step throwing(Exception failure) {
        return variables -> {
            throw failure;
        };
    }

    private static TransactionFailedException refusal() {
        return new TransactionFailedException("51", "no funds").with("errorPayload", "{}");
    }

    private void completedWith(Map<String, Object> variables) {
        verify(client).newCompleteCommand(job);
        verify(complete).variables(variables);
        verify(complete).send();
        verify(client, never()).newFailCommand(job);
    }

    private void failedWith(int retries) {
        verify((FailJobCommandStep1) fail).retries(retries);
        verify(fail).send();
        verify(client, never()).newCompleteCommand(job);
    }

    @Test
    void aStepThatWorksCompletesWithItsVariables() throws Exception {
        run(step(variables -> Map.of("a", 1), FAILED), 3);

        completedWith(Map.of("a", 1));
        verify(complete, times(1)).variables(anyMap());
    }

    @Test
    void aRefusalCompletesWithTheFailureVariables() throws Exception {
        for (StepHandler handler : List.of(step(throwing(refusal()), FAILED), moneyStep(throwing(refusal()), FAILED))) {
            run(handler, 3);

            completedWith(REFUSED);
        }
    }

    @Test
    void ifFailedHasTheLastWord() throws Exception {
        run(step(throwing(refusal()), variables -> {
            assertThat(variables).containsEntry("transactionId", "t1").containsEntry("errorCode", "51");
            return Map.of("errorInformation", "{json}");
        }), 3);

        completedWith(Map.of("errorCode", "51", "errorInformation", "{json}", "errorPayload", "{}"));
    }

    @Test
    void anythingElseIsRetried() throws Exception {
        for (Exception failure : List.of(new IOException("broken"), new IllegalStateException("odd"),
                new HttpServerErrorException(HttpStatus.BAD_GATEWAY))) {
            run(step(throwing(failure), FAILED), 3);
            failedWith(2);
            verify(fail).retryBackoff(Duration.ofSeconds(10));

            run(step(throwing(failure), FAILED), 2);
            failedWith(1);
            verify(fail).retryBackoff(Duration.ofSeconds(60));
        }
    }

    @Test
    void theLastTryOfAPlainStepFailsTheTransaction() throws Exception {
        run(step(throwing(new IOException("broken")), FAILED), 1);

        completedWith(Map.of("transferPrepareFailed", true, "errorInformation", "broken"));
    }

    @Test
    void retriesZeroMeansOneTry() throws Exception {
        run(step(throwing(new IOException("broken")), FAILED), 0);
        completedWith(Map.of("transferPrepareFailed", true, "errorInformation", "broken"));

        run(moneyStep(throwing(new IOException("broken")), FAILED), 0);
        failedWith(0);
    }

    @Test
    void theLastTryOfAMoneyStepStopsForAPerson() throws Exception {
        run(moneyStep(throwing(new IOException("broken")), variables -> {
            throw new AssertionError("ifFailed must not be called");
        }), 1);

        failedWith(0);
    }

    @Test
    void aRefusalOnTheLastTryOfAMoneyStepFailsTheTransaction() throws Exception {
        run(moneyStep(throwing(refusal()), FAILED), 1);

        completedWith(REFUSED);
    }

    @Test
    void withoutAFailureBranchEveryFailureStops() throws Exception {
        for (StepHandler handler : List.of(step(throwing(refusal()), null), moneyStep(throwing(refusal()), null))) {
            run(handler, 3);

            failedWith(0);
        }
    }

    @Test
    void cannotRetryStopsAtOnce() throws Exception {
        Step missing = throwing(new CannotRetryException("Missing setting"));
        for (StepHandler handler : List.of(step(missing, FAILED), moneyStep(missing, FAILED))) {
            run(handler, 3);

            failedWith(0);
            verify(fail).errorMessage("Missing setting");
        }
    }

    @Test
    void aFailedCompleteCommandIsNeverATransactionFailure() {
        ClientStatusException broken = mock(ClientStatusException.class);
        newJob(1);
        when(sent.join()).thenThrow(broken);
        StepHandler handler = step(variables -> Map.of("a", 1), variables -> {
            throw new AssertionError("ifFailed must not be called");
        });

        assertThatThrownBy(() -> handler.handle(client, job)).isSameAs(broken);

        verify(client, never()).newFailCommand(job);
        verify(complete, never()).variables(FAILED.apply(JOB_VARIABLES));
    }

    @Test
    void aFailureThatCannotBeAnnouncedIsRetried() throws Exception {
        StepHandler handler = step(throwing(refusal()), variables -> {
            throw new IllegalStateException("publish failed");
        });

        run(handler, 3);
        failedWith(2);
        verify(fail).retryBackoff(Duration.ofSeconds(10));

        run(handler, 1);
        failedWith(0);
    }

    @Test
    void theIncidentNamesNoCustomer() throws Exception {
        String number = "27710101999";
        Exception noAnswer = new ResourceAccessException("I/O error on GET request for \"http://x/parties/MSISDN/" + number + "\"",
                new ConnectException("Connection refused"));
        String body = "{\"msisdn\":\"" + number + "\"}";
        // the message as RestTemplate's error handler builds it: it quotes the body
        Exception serverError = HttpServerErrorException.create("500 Internal Server Error: \"" + body + "\"",
                HttpStatus.INTERNAL_SERVER_ERROR, "Internal Server Error", HttpHeaders.EMPTY, body.getBytes(StandardCharsets.UTF_8),
                StandardCharsets.UTF_8);
        Exception badJson = null;
        try {
            new ObjectMapper().readTree("x" + number);
        } catch (JsonProcessingException e) {
            badJson = e;
        }
        Map<Exception, String> expected = Map.of(noAnswer, "No answer: ConnectException", serverError, "HTTP 500", badJson,
                "Unreadable JSON");

        ListAppender<ILoggingEvent> log = new ListAppender<>();
        log.start();
        Logger root = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        root.addAppender(log);
        try {
            for (Map.Entry<Exception, String> entry : expected.entrySet()) {
                assertThat(entry.getKey().getMessage()).contains(number); // or the test proves nothing

                run(moneyStep(throwing(entry.getKey()), FAILED), 1);
                verify(fail).errorMessage(entry.getValue());

                run(step(throwing(entry.getKey()), FAILED), 1);
                verify(complete).variables(Map.of("transferPrepareFailed", true, "errorInformation", entry.getValue()));
            }
        } finally {
            root.detachAppender(log);
        }

        List<ILoggingEvent> loud = log.list.stream().filter(event -> event.getLevel().isGreaterOrEqual(Level.WARN)).toList();
        assertThat(loud).hasSize(6).allSatisfy(event -> {
            assertThat(event.getFormattedMessage()).doesNotContain(number);
            assertThat(event.getThrowableProxy()).isNull();
        });
    }
}
