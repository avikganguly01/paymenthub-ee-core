package org.mifos.connector.common.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.verify;

import io.camunda.zeebe.client.ZeebeClient;
import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.camunda.zeebe.client.api.worker.JobHandler;
import io.grpc.Status;
import java.time.Duration;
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
            throw new IllegalStateException("broken");
        });

        WorkerHarness.Outcome outcome = zeebe.run("transfer", Map.of(), 2, 1L);

        assertThat(outcome.retriesLeft()).isEqualTo(1);
        assertThat(outcome.backoff()).isZero();
        assertThat(outcome.message()).contains("IllegalStateException: broken");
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
    void aCommandThatIsNotModelledCanBeVerified() {
        worker("transfer", (jobs, job) -> {
            client.newSetVariablesCommand(job.getProcessInstanceKey()).variables(Map.of("a", 1)).send().join();
            client.newResolveIncidentCommand(7).send().join();
        });

        zeebe.run("transfer", Map.of(), 3, 42L);

        verify(client).newSetVariablesCommand(42L);
        verify(client).newResolveIncidentCommand(7);
    }

    private void start(String process) {
        client.newCreateInstanceCommand().bpmnProcessId(process).latestVersion().variables(Map.of("id", "T1")).send().join();
    }
}
