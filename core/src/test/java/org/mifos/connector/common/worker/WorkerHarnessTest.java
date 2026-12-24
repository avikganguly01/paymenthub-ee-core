package org.mifos.connector.common.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import io.camunda.zeebe.client.ZeebeClient;
import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.camunda.zeebe.client.api.worker.JobHandler;
import io.grpc.Status;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;

class WorkerHarnessTest {

    private final WorkerHarness zeebe = new WorkerHarness();
    private final ZeebeClient client = zeebe.client();

    private void worker(String jobType, JobHandler handler) {
        client.newWorker().jobType(jobType).handler(handler).name(jobType).maxJobsActive(10).timeout(Duration.ofMinutes(1)).open();
    }

    @Test
    void aWorkerThatCompletes() {
        worker("transfer", (jobs, job) -> jobs.newCompleteCommand(job.getKey())
                .variables(Map.of("amount", job.getVariablesAsMap().get("amount"), "instance", job.getProcessInstanceKey())).send().join());
        worker("nothing-to-say", (jobs, job) -> jobs.newCompleteCommand(job).send().join());

        WorkerHarness.Outcome outcome = zeebe.run("transfer", Map.of("amount", "10"), 3, 42L);

        assertThat(zeebe.jobTypes()).containsExactlyInAnyOrder("transfer", "nothing-to-say");
        assertThat(outcome.completed()).containsExactlyInAnyOrderEntriesOf(Map.of("amount", "10", "instance", 42));
        assertThat(outcome.retriesLeft()).isNull();
        assertThat(zeebe.run("nothing-to-say", Map.of()).completed()).isEmpty();
    }

    @Test
    void aWorkerThatFailsWithBackoff() {
        worker("transfer", (jobs, job) -> jobs.newFailCommand(job.getKey()).retries(job.getRetries() - 1)
                .retryBackoff(Duration.ofSeconds(10)).errorMessage("T1: 503").variables(Map.of("seen", true)).send().join());

        WorkerHarness.Outcome outcome = zeebe.run("transfer", Map.of());

        assertThat(outcome).isEqualTo(new WorkerHarness.Outcome(null, 2, Duration.ofSeconds(10), "T1: 503"));
    }

    @Test
    void aWorkerThatThrowsIsFailedAsTheClientDoesIt() {
        worker("transfer", (jobs, job) -> {
            throw new RuntimeException("T1 failed", new RuntimeException("payee 919999999999"));
        });

        WorkerHarness.Outcome outcome = zeebe.run("transfer", Map.of(), 2, 1L);

        assertThat(outcome.retriesLeft()).isEqualTo(1);
        assertThat(outcome.backoff()).isZero();
        assertThat(outcome.message()).contains("T1 failed", "payee 919999999999", "\tat ");
    }

    @Test
    void afterTheFirstCommandALaterOneIsRefused() {
        List<Status.Code> refused = new ArrayList<>();
        worker("completes", (jobs, job) -> {
            jobs.newCompleteCommand(job).send().join();
            refused.add(((ClientStatusException) catchThrowable(() -> jobs.newFailCommand(job).retries(2).send().join())).getStatusCode());
            throw new IllegalStateException("after completing");
        });
        worker("fails", (jobs, job) -> {
            jobs.newFailCommand(job).retries(2).retryBackoff(Duration.ofSeconds(10)).errorMessage("503").send().join();
            // a forgotten return
            refused.add(((ClientStatusException) catchThrowable(() -> jobs.newCompleteCommand(job).send().join())).getStatusCode());
        });

        assertThat(zeebe.run("completes", Map.of())).isEqualTo(new WorkerHarness.Outcome(Map.of(), null, null, null));
        assertThat(zeebe.run("fails", Map.of())).isEqualTo(new WorkerHarness.Outcome(null, 2, Duration.ofSeconds(10), "503"));
        assertThat(refused).containsExactly(Status.Code.NOT_FOUND, Status.Code.FAILED_PRECONDITION);
    }

    @Test
    void aCommandForAnotherKeyIsNotFound() {
        List<Throwable> refused = new ArrayList<>();
        worker("transfer",
                (jobs, job) -> refused.add(catchThrowable(() -> jobs.newCompleteCommand(job.getProcessInstanceKey()).send().join())));

        assertThat(zeebe.run("transfer", Map.of()).completed()).isNull();
        assertThat(refused).singleElement().isInstanceOfSatisfying(ClientStatusException.class,
                e -> assertThat(e.getStatusCode()).isEqualTo(Status.Code.NOT_FOUND));
    }

    @Test
    void missingVariablesAreRejectedAsByTheClient() {
        worker("transfer", (jobs, job) -> jobs.newCompleteCommand(job).variables((Object) null).send());

        assertThat(zeebe.run("transfer", Map.of()).message()).contains("IllegalArgumentException");
    }

    @Test
    void aTextPassedAsAnObjectIsNotReadAsJson() {
        // the client makes a JSON string of it, which a broker refuses as variables
        Object text = "{\"a\":1}";
        worker("as-object", (jobs, job) -> jobs.newCompleteCommand(job).variables(text).send().join());
        worker("as-json", (jobs, job) -> jobs.newCompleteCommand(job).variables((String) text).send().join());

        assertThat(zeebe.run("as-object", Map.of()).completed()).isNull();
        assertThat(zeebe.run("as-json", Map.of()).completed()).isEqualTo(Map.of("a", 1));
    }

    @Test
    void aWorkerThatDoesNeither() {
        // a command that is built but not sent tells Zeebe nothing
        worker("transfer", (jobs, job) -> jobs.newCompleteCommand(job));

        assertThat(zeebe.run("transfer", Map.of())).isEqualTo(new WorkerHarness.Outcome(null, null, null, null));
    }

    @Test
    void aWorkerThatPublishesAMessage() {
        worker("callback", (jobs, job) -> client.newPublishMessageCommand().messageName("callback").correlationKey("T1").messageId("m1")
                .timeToLive(Duration.ofSeconds(30)).variables(Map.of("state", "COMMITTED")).send().join());

        zeebe.run("callback", Map.of());

        assertThat(zeebe.messages())
                .containsExactly(new WorkerHarness.Message("callback", "T1", "m1", Duration.ofSeconds(30), Map.of("state", "COMMITTED")));
    }

    @Test
    void aJsonObjectArrivesAsABrokerWouldSeeIt() {
        worker("transfer", (jobs, job) -> jobs.newCompleteCommand(job).variables(Map.of("body", new JSONObject().put("a", 1))).send());

        assertThat(zeebe.run("transfer", Map.of()).completed().get("body")).asInstanceOf(InstanceOfAssertFactories.MAP)
                .containsEntry("empty", false).doesNotContainKey("a");
    }

    @Test
    void processStartsAreRememberedAndCanBeRefused() {
        zeebe.failStarts(Status.Code.NOT_FOUND);

        assertThatThrownBy(() -> start("unknown")).isInstanceOfSatisfying(ClientStatusException.class,
                e -> assertThat(e.getStatusCode()).isEqualTo(Status.Code.NOT_FOUND));
        start("transfer");

        assertThat(zeebe.started()).containsExactly(new WorkerHarness.Started("transfer", Map.of("id", "T1")));
    }

    @Test
    void messagesCanBeRefused() {
        zeebe.failMessages(Status.Code.ALREADY_EXISTS);

        assertThatThrownBy(() -> publish("T1")).isInstanceOfSatisfying(ClientStatusException.class,
                e -> assertThat(e.getStatusCode()).isEqualTo(Status.Code.ALREADY_EXISTS));
        publish("T2");

        assertThat(zeebe.messages()).extracting(WorkerHarness.Message::correlationKey).containsExactly("T2");
    }

    @Test
    void clearForgetsWhatHappenedAndKeepsTheWorkers() {
        List<Long> jobKeys = new ArrayList<>();
        worker("transfer", (jobs, job) -> {
            jobKeys.add(job.getKey());
            jobs.newFailCommand(job).retries(2).send().join();
        });
        zeebe.run("transfer", Map.of());
        publish("T1");
        start("transfer");
        zeebe.failStarts(Status.Code.NOT_FOUND);
        zeebe.failMessages(Status.Code.UNAVAILABLE);

        zeebe.clear();

        assertThat(zeebe.messages()).isEmpty();
        assertThat(zeebe.started()).isEmpty();
        // a failed job that is still remembered would be refused as FAILED_PRECONDITION
        assertThatThrownBy(() -> client.newCompleteCommand(jobKeys.get(0)).send().join())
                .isInstanceOfSatisfying(ClientStatusException.class, e -> assertThat(e.getStatusCode()).isEqualTo(Status.Code.NOT_FOUND));
        publish("T2");
        start("transfer");
        assertThat(zeebe.run("transfer", Map.of()).retriesLeft()).isEqualTo(2);
    }

    @Test
    void theJobsAndTheJobTimeOfAWorkerCanBeRead() {
        worker("transfer", (jobs, job) -> {});

        assertThat(zeebe.maxJobsActive("transfer")).isEqualTo(10);
        assertThat(zeebe.timeout("transfer")).isEqualTo(Duration.ofMinutes(1));
    }

    private void publish(String correlationKey) {
        client.newPublishMessageCommand().messageName("callback").correlationKey(correlationKey).send().join();
    }

    private void start(String process) {
        client.newCreateInstanceCommand().bpmnProcessId(process).latestVersion().variables(Map.of("id", "T1")).send().join();
    }
}
