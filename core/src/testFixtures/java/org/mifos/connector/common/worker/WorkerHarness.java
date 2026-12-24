package org.mifos.connector.common.worker;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.RETURNS_DEFAULTS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.withSettings;

import io.camunda.zeebe.client.ZeebeClient;
import io.camunda.zeebe.client.api.ZeebeFuture;
import io.camunda.zeebe.client.api.command.CompleteJobCommandStep1;
import io.camunda.zeebe.client.api.command.CreateProcessInstanceCommandStep1;
import io.camunda.zeebe.client.api.command.FailJobCommandStep1;
import io.camunda.zeebe.client.api.command.FinalCommandStep;
import io.camunda.zeebe.client.api.command.PublishMessageCommandStep1;
import io.camunda.zeebe.client.api.response.ActivatedJob;
import io.camunda.zeebe.client.api.response.CompleteJobResponse;
import io.camunda.zeebe.client.api.response.FailJobResponse;
import io.camunda.zeebe.client.api.response.ProcessInstanceEvent;
import io.camunda.zeebe.client.api.response.PublishMessageResponse;
import io.camunda.zeebe.client.api.worker.JobHandler;
import io.camunda.zeebe.client.api.worker.JobWorker;
import io.camunda.zeebe.client.api.worker.JobWorkerBuilderStep1;
import io.camunda.zeebe.client.impl.ZeebeClientFutureImpl;
import io.camunda.zeebe.client.impl.ZeebeObjectMapper;
import io.camunda.zeebe.client.impl.command.ArgumentUtil;
import io.camunda.zeebe.client.impl.response.ActivatedJobImpl;
import io.camunda.zeebe.client.impl.worker.JobRunnableFactoryImpl;
import io.camunda.zeebe.gateway.protocol.GatewayOuterClass;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.InputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Stands in for Zeebe: remembers the workers a service opens and runs one of them. It uses internal classes (impl) of
 * the Zeebe client, so check it when zeebeVersion in gradle.properties changes.
 */
public final class WorkerHarness {

    public record Message(String name, String correlationKey, String messageId, Duration timeToLive, Map<String, Object> variables) {
    }

    public record Started(String bpmnProcessId, Map<String, Object> variables) {
    }

    /**
     * What the worker told Zeebe first; Zeebe refuses later commands for the same job. All fields are null if it told
     * Zeebe nothing. Variables given to a fail command are not kept.
     */
    public record Outcome(Map<String, Object> completed, Integer retriesLeft, Duration backoff, String message) {
    }

    private static final ZeebeObjectMapper MAPPER = new ZeebeObjectMapper();
    private static final Outcome NOTHING = new Outcome(null, null, null, null);

    private final ZeebeClient client = mock(ZeebeClient.class, RETURNS_DEEP_STUBS);
    // what each open worker was given, by job type
    private final Map<String, Map<String, Object>> workers = new ConcurrentHashMap<>();
    private final Map<Long, Outcome> outcomes = new ConcurrentHashMap<>();
    private final List<Message> messages = new CopyOnWriteArrayList<>();
    private final List<Started> started = new CopyOnWriteArrayList<>();
    // as high as a broker's keys, so that no other number a worker has at hand passes for a job key
    private final AtomicLong jobKeys = new AtomicLong(1L << 51);
    private final AtomicReference<Status.Code> startError = new AtomicReference<>();
    private final AtomicReference<Status.Code> messageError = new AtomicReference<>();

    public WorkerHarness() {
        doAnswer(call -> worker()).when(client).newWorker();
        doAnswer(call -> complete(call.getArgument(0))).when(client).newCompleteCommand(anyLong());
        doAnswer(call -> complete(call.<ActivatedJob>getArgument(0).getKey())).when(client).newCompleteCommand(any(ActivatedJob.class));
        doAnswer(call -> fail(call.getArgument(0))).when(client).newFailCommand(anyLong());
        doAnswer(call -> fail(call.<ActivatedJob>getArgument(0).getKey())).when(client).newFailCommand(any(ActivatedJob.class));
        doAnswer(call -> publish()).when(client).newPublishMessageCommand();
        doAnswer(call -> createInstance()).when(client).newCreateInstanceCommand();
    }

    public ZeebeClient client() {
        return client;
    }

    public Set<String> jobTypes() {
        return Set.copyOf(workers.keySet());
    }

    /** Null if the worker was opened without it. */
    public Integer maxJobsActive(String jobType) {
        return (Integer) opened(jobType).get("maxJobsActive");
    }

    /** The job time: how long a job belongs to this worker. Null if the worker was opened without it. */
    public Duration timeout(String jobType) {
        Object timeout = opened(jobType).get("timeout");
        // the client also takes milliseconds
        return timeout instanceof Long millis ? Duration.ofMillis(millis) : (Duration) timeout;
    }

    public Outcome run(String jobType, Map<String, Object> variables) {
        return run(jobType, variables, 3, 1);
    }

    public Outcome run(String jobType, Map<String, Object> variables, int retries, long processInstanceKey) {
        JobHandler handler = (JobHandler) opened(jobType).get("handler");
        ActivatedJob job = new ActivatedJobImpl(MAPPER,
                GatewayOuterClass.ActivatedJob.newBuilder().setKey(jobKeys.incrementAndGet()).setType(jobType).setRetries(retries)
                        .setProcessInstanceKey(processInstanceKey).setBpmnProcessId("process").setElementId("element").setWorker("worker")
                        .setCustomHeaders("{}").setVariables(MAPPER.toJson(variables)).build());
        outcomes.put(job.getKey(), NOTHING);
        // the client's own code: if the handler throws, it fails the job with the whole stack trace as the message
        new JobRunnableFactoryImpl(client, handler).create(job, () -> {}).run();
        return outcomes.get(job.getKey());
    }

    public List<Message> messages() {
        return new ArrayList<>(messages);
    }

    public List<Started> started() {
        return new ArrayList<>(started);
    }

    /** The next process start is refused with this code. */
    public void failStarts(Status.Code code) {
        startError.set(code);
    }

    /** The next message is refused with this code. */
    public void failMessages(Status.Code code) {
        messageError.set(code);
    }

    /** Forgets all jobs, messages, started workflows and planned failures. The workers stay open. */
    public void clear() {
        outcomes.clear();
        messages.clear();
        started.clear();
        startError.set(null);
        messageError.set(null);
    }

    private Map<String, Object> opened(String jobType) {
        Map<String, Object> given = workers.get(jobType);
        if (given == null) {
            throw new IllegalArgumentException("No worker for job type " + jobType + "; open are " + workers.keySet());
        }
        return given;
    }

    private Object worker() {
        return command(JobWorkerBuilderStep1.class, given -> {
            workers.put((String) given.get("jobType"), given);
            return mock(JobWorker.class);
        }, JobWorkerBuilderStep1.JobWorkerBuilderStep2.class, JobWorkerBuilderStep1.JobWorkerBuilderStep3.class);
    }

    private Object complete(long jobKey) {
        return command(CompleteJobCommandStep1.class, given -> {
            tell(jobKey, new Outcome(variables(given), null, null, null));
            return mock(CompleteJobResponse.class);
        }, FinalCommandStep.class);
    }

    private Object fail(long jobKey) {
        return command(FailJobCommandStep1.class, given -> {
            tell(jobKey, new Outcome(null, (Integer) given.get("retries"), (Duration) given.getOrDefault("retryBackoff", Duration.ZERO),
                    (String) given.get("errorMessage")));
            return mock(FailJobResponse.class);
        }, FailJobCommandStep1.FailJobCommandStep2.class);
    }

    // Stricter than a broker in one case: after a failure with tries left and no backoff,
    // a broker still takes a command until a worker gets the job again.
    private void tell(long jobKey, Outcome outcome) {
        if (!outcomes.replace(jobKey, NOTHING, outcome)) {
            Outcome first = outcomes.get(jobKey);
            Status refusal = first != null && first.completed() == null ? Status.FAILED_PRECONDITION : Status.NOT_FOUND;
            throw refusal.withDescription("Job " + jobKey + " is unknown, completed or failed").asRuntimeException();
        }
    }

    private Object publish() {
        return command(PublishMessageCommandStep1.class, given -> {
            refuseIfPlanned(messageError);
            messages.add(new Message((String) given.get("messageName"), (String) given.get("correlationKey"),
                    (String) given.get("messageId"), (Duration) given.getOrDefault("timeToLive", Duration.ofHours(1)), variables(given)));
            return mock(PublishMessageResponse.class);
        }, PublishMessageCommandStep1.PublishMessageCommandStep2.class, PublishMessageCommandStep1.PublishMessageCommandStep3.class);
    }

    private Object createInstance() {
        return command(CreateProcessInstanceCommandStep1.class, given -> {
            refuseIfPlanned(startError);
            started.add(new Started((String) given.get("bpmnProcessId"), variables(given)));
            return mock(ProcessInstanceEvent.class);
        }, CreateProcessInstanceCommandStep1.CreateProcessInstanceCommandStep2.class,
                CreateProcessInstanceCommandStep1.CreateProcessInstanceCommandStep3.class);
    }

    private static void refuseIfPlanned(AtomicReference<Status.Code> planned) {
        Status.Code code = planned.getAndSet(null);
        if (code != null) {
            throw Status.fromCode(code).asRuntimeException();
        }
    }

    // One mock stands for all the steps of a command. It notes what each step is given; send() or open() acts on it.
    private static <T> T command(Class<T> first, Function<Map<String, Object>, Object> act, Class<?>... next) {
        Map<String, Object> given = new HashMap<>();
        return mock(first, withSettings().extraInterfaces(next).defaultAnswer(call -> {
            switch (call.getMethod().getName()) {
                case "open":
                    return act.apply(given);
                case "send":
                    return send(() -> act.apply(given));
                case "variables":
                    given.put("variables", asBrokerSees(call.getMethod().getParameterTypes()[0], call.getArgument(0)));
                break;
                case "variable":
                    given.put("variables", asBrokerSees(Map.class, Collections.singletonMap(call.getArgument(0), call.getArgument(1))));
                break;
                default:
                    if (call.getArguments().length == 1) {
                        // stricter than the client, which accepts null for a few of these, such as name
                        given.put(call.getMethod().getName(), Objects.requireNonNull(call.getArgument(0)));
                    }
            }
            return call.getMethod().getReturnType().isInstance(call.getMock()) ? call.getMock() : RETURNS_DEFAULTS.answer(call);
        }));
    }

    // As in the client, the declared type decides: a String is JSON,
    // but a String passed as an Object becomes a JSON string.
    private static Map<String, Object> asBrokerSees(Class<?> declared, Object variables) {
        ArgumentUtil.ensureNotNull("variables", variables);
        String json = declared == String.class ? (String) variables
                : declared == InputStream.class ? MAPPER.validateJson("variables", (InputStream) variables) : MAPPER.toJson(variables);
        return MAPPER.fromJsonAsMap(json);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> variables(Map<String, Object> given) {
        return (Map<String, Object>) given.getOrDefault("variables", Map.of());
    }

    private static <T> ZeebeFuture<T> send(Supplier<T> answer) {
        ZeebeClientFutureImpl<T, Object> sent = new ZeebeClientFutureImpl<>();
        try {
            sent.complete(answer.get());
        } catch (StatusRuntimeException e) {
            sent.completeExceptionally(e);
        }
        return sent;
    }
}
