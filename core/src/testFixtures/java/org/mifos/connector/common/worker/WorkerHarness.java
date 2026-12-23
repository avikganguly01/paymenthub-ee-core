package org.mifos.connector.common.worker;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.RETURNS_DEFAULTS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import io.camunda.zeebe.client.ZeebeClient;
import io.camunda.zeebe.client.api.ZeebeFuture;
import io.camunda.zeebe.client.api.command.ClientException;
import io.camunda.zeebe.client.api.command.ClientStatusException;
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
import io.camunda.zeebe.client.impl.ZeebeObjectMapper;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;

/** Stands in for Zeebe: remembers the workers a service opens and runs one of them. */
public final class WorkerHarness {

    public record Message(String name, String correlationKey, String messageId, Duration timeToLive, Map<String, Object> variables) {
    }

    public record Started(String bpmnProcessId, Map<String, Object> variables) {
    }

    /** What the worker told Zeebe. All fields are null if it told Zeebe nothing. */
    public record Outcome(Map<String, Object> completed, Integer retriesLeft, Duration backoff, String message) {
    }

    private static final ZeebeObjectMapper MAPPER = new ZeebeObjectMapper();

    private final ZeebeClient client = mock(ZeebeClient.class, RETURNS_DEEP_STUBS);
    private final Map<String, JobHandler> handlers = new ConcurrentHashMap<>();
    private final Map<Long, Outcome> outcomes = new ConcurrentHashMap<>();
    private final List<Message> messages = new CopyOnWriteArrayList<>();
    private final List<Started> started = new CopyOnWriteArrayList<>();
    private final AtomicLong jobKeys = new AtomicLong();
    private volatile Status.Code startError;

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
        return Set.copyOf(handlers.keySet());
    }

    public Outcome run(String jobType, Map<String, Object> variables) {
        return run(jobType, variables, 3, 1);
    }

    public Outcome run(String jobType, Map<String, Object> variables, int retries, long processInstanceKey) {
        JobHandler handler = handlers.get(jobType);
        if (handler == null) {
            throw new IllegalArgumentException("No worker for job type " + jobType + "; open are " + handlers.keySet());
        }
        ActivatedJob job = job(jobType, MAPPER.toJson(variables), retries, processInstanceKey);
        try {
            handler.handle(client, job);
        } catch (Exception e) {
            // as the client's own worker does, which sends the whole stack trace as the message
            client.newFailCommand(job.getKey()).retries(job.getRetries() - 1).errorMessage(e.toString()).send();
        }
        return outcomes.getOrDefault(job.getKey(), new Outcome(null, null, null, null));
    }

    public List<Message> messages() {
        return new ArrayList<>(messages);
    }

    public List<Started> started() {
        return new ArrayList<>(started);
    }

    public void failStarts(Status.Code code) {
        startError = code;
    }

    private ActivatedJob job(String jobType, String json, int retries, long processInstanceKey) {
        ActivatedJob job = mock(ActivatedJob.class);
        when(job.getKey()).thenReturn(jobKeys.incrementAndGet());
        when(job.getType()).thenReturn(jobType);
        when(job.getRetries()).thenReturn(retries);
        when(job.getProcessInstanceKey()).thenReturn(processInstanceKey);
        when(job.getVariables()).thenReturn(json);
        when(job.getVariablesAsMap()).thenAnswer(call -> MAPPER.fromJsonAsMap(json));
        when(job.getVariablesAsType(any())).thenAnswer(call -> MAPPER.fromJson(json, call.getArgument(0)));
        when(job.getVariable(anyString())).thenAnswer(call -> {
            Map<String, Object> variables = MAPPER.fromJsonAsMap(json);
            if (!variables.containsKey(call.<String>getArgument(0))) {
                throw new ClientException("The variable " + call.getArgument(0) + " is not available");
            }
            return variables.get(call.<String>getArgument(0));
        });
        return job;
    }

    private Object worker() {
        return command(JobWorkerBuilderStep1.class, given -> {
            handlers.put((String) given.get("jobType"), (JobHandler) given.get("handler"));
            return mock(JobWorker.class);
        }, JobWorkerBuilderStep1.JobWorkerBuilderStep2.class, JobWorkerBuilderStep1.JobWorkerBuilderStep3.class);
    }

    private Object complete(long jobKey) {
        return command(CompleteJobCommandStep1.class, given -> {
            outcomes.put(jobKey, new Outcome(variables(given), null, null, null));
            return mock(CompleteJobResponse.class);
        }, FinalCommandStep.class);
    }

    private Object fail(long jobKey) {
        return command(FailJobCommandStep1.class, given -> {
            outcomes.put(jobKey, new Outcome(null, (Integer) given.get("retries"),
                    (Duration) given.getOrDefault("retryBackoff", Duration.ZERO), (String) given.get("errorMessage")));
            return mock(FailJobResponse.class);
        }, FailJobCommandStep1.FailJobCommandStep2.class);
    }

    private Object publish() {
        return command(PublishMessageCommandStep1.class, given -> {
            messages.add(new Message((String) given.get("messageName"), (String) given.get("correlationKey"),
                    (String) given.get("messageId"), (Duration) given.get("timeToLive"), variables(given)));
            return mock(PublishMessageResponse.class);
        }, PublishMessageCommandStep1.PublishMessageCommandStep2.class, PublishMessageCommandStep1.PublishMessageCommandStep3.class);
    }

    private Object createInstance() {
        return command(CreateProcessInstanceCommandStep1.class, given -> {
            Status.Code error = startError;
            if (error != null) {
                startError = null;
                throw Status.fromCode(error).asRuntimeException();
            }
            started.add(new Started((String) given.get("bpmnProcessId"), variables(given)));
            return mock(ProcessInstanceEvent.class);
        }, CreateProcessInstanceCommandStep1.CreateProcessInstanceCommandStep2.class,
                CreateProcessInstanceCommandStep1.CreateProcessInstanceCommandStep3.class);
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
                    given.put("variables", asBrokerSees(call.getArgument(0)));
                break;
                case "variable":
                    given.put("variables", asBrokerSees(Collections.singletonMap(call.getArgument(0), call.getArgument(1))));
                break;
                default:
                    if (call.getArguments().length == 1) {
                        given.put(call.getMethod().getName(), call.getArgument(0));
                    }
            }
            return call.getMethod().getReturnType().isInstance(call.getMock()) ? call.getMock() : RETURNS_DEFAULTS.answer(call);
        }));
    }

    private static Map<String, Object> asBrokerSees(Object variables) throws IOException {
        String json = variables instanceof String text ? text
                : variables instanceof InputStream stream ? new String(stream.readAllBytes(), StandardCharsets.UTF_8)
                        : MAPPER.toJson(variables);
        return MAPPER.fromJsonAsMap(json);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> variables(Map<String, Object> given) {
        return (Map<String, Object>) given.getOrDefault("variables", Map.of());
    }

    private static <T> ZeebeFuture<T> send(Supplier<T> answer) {
        Sent<T> sent = new Sent<>();
        try {
            sent.complete(answer.get());
        } catch (StatusRuntimeException e) {
            sent.completeExceptionally(e);
        }
        return sent;
    }

    // Fails as the client's future does: join() throws ClientStatusException.
    private static final class Sent<T> extends CompletableFuture<T> implements ZeebeFuture<T> {

        @Override
        public T join() {
            try {
                return super.join();
            } catch (CompletionException e) {
                throw new ClientStatusException(((StatusRuntimeException) e.getCause()).getStatus(), e);
            }
        }

        @Override
        public T join(long timeout, TimeUnit unit) {
            return join();
        }
    }
}
