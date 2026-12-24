package org.mifos.connector.common.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mifos.connector.common.worker.StepHandler.moneyStep;
import static org.mifos.connector.common.worker.StepHandler.step;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.api.ZeebeFuture;
import io.camunda.zeebe.client.api.command.CompleteJobCommandStep1;
import io.camunda.zeebe.client.api.response.ActivatedJob;
import io.camunda.zeebe.client.api.response.CompleteJobResponse;
import io.grpc.Status;
import java.io.IOException;
import java.net.ConnectException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.mifos.connector.common.worker.WorkerHarness.Outcome;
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

    private final WorkerHarness zeebe = new WorkerHarness();

    private Outcome run(StepHandler handler, int retries) {
        zeebe.client().newWorker().jobType("transfer").handler(handler).open();
        return zeebe.run("transfer", JOB_VARIABLES, retries, 1);
    }

    private static Outcome completed(Map<String, Object> variables) {
        return new Outcome(variables, null, null, null);
    }

    private static Outcome failed(int retriesLeft, int backoffSeconds, String message) {
        return new Outcome(null, retriesLeft, Duration.ofSeconds(backoffSeconds), message);
    }

    private static Step throwing(Throwable failure) {
        return variables -> {
            if (failure instanceof Error error) {
                throw error;
            }
            throw (Exception) failure;
        };
    }

    private static TransactionFailedException refusal() {
        return new TransactionFailedException("51", "no funds").with("errorPayload", "{}");
    }

    @Test
    void aStepThatWorksCompletesWithItsVariables() {
        assertThat(run(step(variables -> Map.of("a", 1), FAILED), 3)).isEqualTo(completed(Map.of("a", 1)));

        verify(zeebe.client(), never()).newFailCommand(any(ActivatedJob.class));
    }

    @Test
    void aRefusalCompletesWithTheFailureVariables() {
        for (StepHandler handler : List.of(step(throwing(refusal()), FAILED), moneyStep(throwing(refusal()), FAILED))) {
            assertThat(run(handler, 3)).isEqualTo(completed(REFUSED));
        }
    }

    @Test
    void ifFailedHasTheLastWord() {
        StepHandler handler = step(throwing(refusal()), variables -> {
            assertThat(variables).containsEntry("transactionId", "t1").containsEntry("errorCode", "51");
            return Map.of("errorInformation", "{json}");
        });

        assertThat(run(handler, 3)).isEqualTo(completed(Map.of("errorCode", "51", "errorInformation", "{json}", "errorPayload", "{}")));
    }

    @Test
    void anythingElseIsRetried() {
        Map<Throwable, String> expected = new HashMap<>();
        expected.put(new IOException("broken"), "IOException");
        expected.put(new IllegalStateException("odd"), "IllegalStateException");
        expected.put(new TryAgainException("T1 is still being processed"), "T1 is still being processed");
        expected.put(new HttpServerErrorException(HttpStatus.BAD_GATEWAY), "HTTP 502");
        expected.put(new NoClassDefFoundError("a/Missing"), "NoClassDefFoundError");

        expected.forEach((failure, text) -> {
            for (StepHandler handler : List.of(step(throwing(failure), FAILED), moneyStep(throwing(failure), FAILED))) {
                assertThat(run(handler, 3)).isEqualTo(failed(2, 10, text));
                assertThat(run(handler, 2)).isEqualTo(failed(1, 60, text));
            }
        });
        verify(zeebe.client(), never()).newCompleteCommand(any(ActivatedJob.class));
    }

    @Test
    void theLastTryOfAPlainStepFailsTheTransaction() {
        for (Throwable failure : List.of(new IOException("broken"), new NoClassDefFoundError("a/Missing"))) {
            assertThat(run(step(throwing(failure), FAILED), 1))
                    .isEqualTo(completed(Map.of("transferPrepareFailed", true, "errorInformation", failure.getClass().getSimpleName())));
        }
    }

    @Test
    void retriesZeroMeansOneTry() {
        assertThat(run(step(throwing(new IOException("broken")), FAILED), 0))
                .isEqualTo(completed(Map.of("transferPrepareFailed", true, "errorInformation", "IOException")));
        assertThat(run(moneyStep(throwing(new IOException("broken")), FAILED), 0)).isEqualTo(failed(0, 10, "IOException"));
    }

    @Test
    void theLastTryOfAMoneyStepStopsForAPerson() {
        AtomicBoolean announced = new AtomicBoolean();
        StepHandler handler = moneyStep(throwing(new IOException("broken")), variables -> {
            announced.set(true);
            return Map.of();
        });

        assertThat(run(handler, 1)).isEqualTo(failed(0, 10, "IOException"));
        assertThat(announced).isFalse();
    }

    @Test
    void aRefusalOnTheLastTryOfAMoneyStepFailsTheTransaction() {
        assertThat(run(moneyStep(throwing(refusal()), FAILED), 1)).isEqualTo(completed(REFUSED));
    }

    @Test
    void withoutAFailureBranchEveryFailureStops() {
        for (StepHandler handler : List.of(step(throwing(refusal()), null), moneyStep(throwing(refusal()), null))) {
            assertThat(run(handler, 3)).isEqualTo(failed(0, 10, "Refused with error code 51"));
        }
        Step broken = throwing(new IOException("broken"));
        for (StepHandler handler : List.of(step(broken, null), moneyStep(broken, null))) {
            assertThat(run(handler, 3)).isEqualTo(failed(2, 10, "IOException"));
            assertThat(run(handler, 1)).isEqualTo(failed(0, 10, "IOException"));
        }
    }

    @Test
    void cannotRetryStopsAtOnce() {
        Step missing = throwing(new CannotRetryException("Missing setting"));
        for (StepHandler handler : List.of(step(missing, FAILED), moneyStep(missing, FAILED))) {
            assertThat(run(handler, 3)).isEqualTo(failed(0, 10, "Missing setting"));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void aFailedCompleteCommandIsNeverATransactionFailure() {
        CompleteJobCommandStep1 complete = mock(CompleteJobCommandStep1.class, RETURNS_SELF);
        ZeebeFuture<CompleteJobResponse> sent = mock(ZeebeFuture.class);
        when(complete.send()).thenReturn(sent);
        when(sent.join()).thenThrow(Status.UNAVAILABLE.withDescription("broker gone").asRuntimeException());
        doReturn(complete).when(zeebe.client()).newCompleteCommand(any(ActivatedJob.class));
        AtomicBoolean announced = new AtomicBoolean();
        StepHandler handler = step(variables -> Map.of("a", 1), variables -> {
            announced.set(true);
            return Map.of();
        });

        Outcome outcome = run(handler, 1);

        // the handler let the error out, so the Zeebe client failed the job: no backoff, the stack trace as the text
        assertThat(outcome.backoff()).isZero();
        assertThat(outcome.message()).contains("broker gone");
        verify(zeebe.client(), never()).newFailCommand(any(ActivatedJob.class));
        assertThat(announced).isFalse();
    }

    @Test
    void aResultThatCannotBeWrittenFailsTheJob() {
        String number = "27710101999";
        Map<String, Object> result = Map.of("msisdn", number, "at", LocalDateTime.of(2026, 12, 24, 0, 0));

        List<ILoggingEvent> loud = loudLinesOf(
                () -> assertThat(run(step(variables -> result, FAILED), 3)).isEqualTo(failed(2, 10, "InternalClientException")));

        assertThat(loud).hasSize(1).allSatisfy(event -> assertNamesNoCustomer(event, number));
    }

    /** The log lines of level WARN or above that the action writes. */
    private static List<ILoggingEvent> loudLinesOf(Runnable action) {
        ListAppender<ILoggingEvent> log = new ListAppender<>();
        log.start();
        Logger root = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        root.addAppender(log);
        try {
            action.run();
        } finally {
            root.detachAppender(log);
        }
        return new ArrayList<>(log.list.stream().filter(event -> event.getLevel().isGreaterOrEqual(Level.WARN)).toList());
    }

    private static void assertNamesNoCustomer(ILoggingEvent event, String number) {
        assertThat(event.getFormattedMessage()).doesNotContain(number);
        assertThat(event.getThrowableProxy()).isNull();
    }

    @Test
    void aFailureThatCannotBeAnnouncedIsRetried() {
        StepHandler handler = step(throwing(refusal()), variables -> {
            throw new IllegalStateException("publish failed");
        });

        assertThat(run(handler, 3)).isEqualTo(failed(2, 10, "IllegalStateException"));
        assertThat(run(handler, 1)).isEqualTo(failed(0, 10, "IllegalStateException"));
    }

    @Test
    void aRepeatedPayeeIsNotNamed() {
        String number = "27710101999";
        Step payees = variables -> Stream.of(number, number).collect(Collectors.toMap(payee -> payee, payee -> (Object) payee));

        List<ILoggingEvent> loud = loudLinesOf(
                () -> assertThat(run(moneyStep(payees, FAILED), 1)).isEqualTo(failed(0, 10, "IllegalStateException")));

        assertThat(loud).hasSize(1).allSatisfy(event -> assertNamesNoCustomer(event, number));
    }

    @Test
    void theIncidentNamesNoCustomer() {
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
        Exception wrapped = new RuntimeException(noAnswer); // its message quotes the cause's
        Exception notANumber = null;
        try {
            Integer.parseInt(number);
        } catch (NumberFormatException e) {
            notANumber = e;
        }
        Map<Exception, String> expected = new HashMap<>();
        expected.put(noAnswer, "No answer: ConnectException");
        expected.put(serverError, "HTTP 500");
        expected.put(badJson, "Unreadable JSON");
        expected.put(wrapped, "RuntimeException");
        expected.put(notANumber, "NumberFormatException");

        List<ILoggingEvent> loud = loudLinesOf(() -> expected.forEach((failure, text) -> {
            assertThat(run(moneyStep(throwing(failure), FAILED), 1)).isEqualTo(failed(0, 10, text));
            assertThat(run(step(throwing(failure), FAILED), 1))
                    .isEqualTo(completed(Map.of("transferPrepareFailed", true, "errorInformation", text)));
        }));

        assertThat(loud).hasSize(10).allSatisfy(event -> assertNamesNoCustomer(event, number));
    }
}
